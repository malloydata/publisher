// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a server says of an extract, on every route that shows SQL, a table or an
 * error: each answer over REST and MCP, each access record, and its log. A save of a
 * version's models names the extract's target by a name of its own, which none of
 * them may hold.
 *
 * A real server over a published version, a DuckLake catalog in Postgres and a
 * Postgres origin. Opt-in: set PUBLISHER_TEST_POSTGRES_URL.
 */

import { DuckDBInstance } from "@duckdb/node-api";
import { PostgresConnection } from "@malloydata/db-postgres";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { zstdDecompressSync } from "zlib";
import {
   SAVED_TARGETS,
   savedTargetPath,
} from "../../../src/service/core/saved_target";
import {
   spawnServer,
   tempDir,
   writeSourcePackage,
   type SpawnedServer,
} from "../../harness/spawn_server";
import { pollFor, TERMINAL_STATUSES } from "../materialization/polling";

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;
const TARGET = "told_orders";
const MODEL = `#(extract) into="credible.${TARGET}"
query: copied is pg.table('public.orders') -> { select: id, name, amount }

source: reader is copied extend {
  measure: revenue is amount.sum()
  view: by_name is { group_by: name; aggregate: revenue }
}
source: by_table is credible.table('${TARGET}') extend { measure: c is count() }
source: orders is pg.table('public.orders') extend {
  #(extract) into="credible.told_names"
  view: names is { group_by: name }
}

#(extract) into="credible.told_totals"
query: totals is by_table -> { group_by: name; aggregate: c }
source: by_total is totals extend { measure: n is count() }
`;
const REPORT = `##| artifact { layout="grid" title="Told"
  tiles=[ "reader -> by_name" ]
}
|##
import "m.malloy"
`;
const NOTEBOOK = `>>>malloy
import "m.malloy"
>>>malloy
run: reader -> by_name
`;
const ANSWERED = [
   "run: reader -> by_name",
   "run: by_table -> { aggregate: c }",
   "run: copied",
   // Its extract reads another extract.
   "run: by_total -> { aggregate: n }",
];
/** The same by name: of a query, and of a view. */
const BY_NAME = [
   { queryName: "copied" },
   { sourceName: "reader", queryName: "by_name" },
];
/** The name as a schema: quoted, or before a table. Messages use the words too. */
const AS_A_SCHEMA = new RegExp(`${SAVED_TARGETS}(\\\\*["'\`]|\\.\\w)`, "i");
/** One environment publishes the package, the other is watched and serves its folder. */
const PUBLISHED = "e1";
const WATCHED = "e2";
/** Queries that fail, each at another step. */
const FAILS = {
   "an unknown field": "run: reader -> { group_by: nowhere }",
   "a type that does not fit": "run: by_table -> { select: x is name + 1 }",
   "a value that does not convert":
      "run: by_table -> { select: x is name::number }",
};

describe.skipIf(!url)("what a server says of an extract", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const catalogDb = `extract_told_catalog_${token}`;
   const originDb = `extract_told_origin_${token}`;
   const lake = tempDir("extract-told-lake-");
   const pkg = writeSourcePackage("told", {
      "m.malloy": MODEL,
      "report.malloy": REPORT,
      "nb.malloynb": NOTEBOOK,
   });
   let admin: PostgresConnection;
   let attach: string;
   let server: SpawnedServer | undefined;
   /** Every answer so far, by what was asked. */
   const told: [asked: string, answer: string][] = [];

   /** Run `statements` on the managed database, as its host. */
   async function asHost(...statements: string[]) {
      const instance = await DuckDBInstance.create(":memory:");
      const c = await instance.connect();
      try {
         for (const each of [
            "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
            attach,
         ]) {
            await c.run(each);
         }
         let rows: Record<string, unknown>[] = [];
         for (const each of statements) {
            rows = (await c.runAndReadAll(each)).getRowObjects();
         }
         return rows;
      } finally {
         c.closeSync();
         instance.closeSync();
      }
   }

   async function rest(route: string, body?: unknown) {
      const res = await fetch(
         `${server!.baseUrl}/api/v0${route}`,
         body === undefined
            ? undefined
            : {
                 method: "POST",
                 headers: { "content-type": "application/json" },
                 body: JSON.stringify(body),
              },
      );
      const text = await res.text();
      told.push([`${route} ${JSON.stringify(body)}`, text]);
      return { status: res.status, text };
   }
   const routeOf = (environment: string) =>
      `/environments/${environment}/packages/told`;
   const ask = (environment: string, query: string) =>
      rest(`${routeOf(environment)}/models/m.malloy/query`, { query });

   async function tool(name: string, args: Record<string, unknown>) {
      const client = new Client({ name: "told-names", version: "1.0.0" });
      await client.connect(
         new StreamableHTTPClientTransport(
            new URL(`http://127.0.0.1:${server!.mcpPort}/mcp`),
         ),
      );
      try {
         const result = await client.callTool({ name, arguments: args });
         const text = JSON.stringify(result);
         told.push([`${name} ${JSON.stringify(args)}`, text]);
         return { isError: result.isError ?? false, text };
      } finally {
         await client.close();
      }
   }
   const askTool = (environmentName: string, query: string) =>
      tool("execute_query", {
         environmentName,
         packageName: "told",
         modelPath: "m.malloy",
         query,
      });

   async function build(environment: string) {
      const PKG = routeOf(environment);
      const { text } = await rest(`${PKG}/materializations`, {
         forceRefresh: true,
      });
      const { id } = JSON.parse(text) as { id: string };
      return pollFor(
         async () =>
            JSON.parse((await rest(`${PKG}/materializations/${id}`)).text) as {
               status: string;
            },
         ({ status }) => TERMINAL_STATUSES.includes(status),
         "the build did not settle",
         120_000,
      );
   }

   /** The access records logged so far, a line each. */
   const records = () =>
      server!
         .output()
         .split("\n")
         .filter((line) => line.includes("Access record"));

   /** Each read of the package in `environment` that shows SQL, a table or an error. */
   async function askEverything(environment: string, originIsGone: boolean) {
      const PKG = routeOf(environment);
      const named = { environmentName: environment, packageName: "told" };
      const inModel = { ...named, modelPath: "m.malloy" };
      for (const request of [
         ...[...ANSWERED, ...Object.values(FAILS)].map((query) => ({ query })),
         ...BY_NAME,
      ]) {
         for (const compactJson of [false, true]) {
            await rest(`${PKG}/models/m.malloy/query`, {
               ...request,
               compactJson,
            });
         }
         await tool("execute_query", { ...inModel, ...request });
         await tool("report_api", {
            ...named,
            operation: "query",
            path: "m.malloy",
            body: request,
         });
      }
      for (const query of [...ANSWERED, ...Object.values(FAILS)]) {
         for (const scope of ["append", "file"]) {
            await rest(`${PKG}/models/m.malloy/compile`, {
               source: scope === "append" ? query : `${MODEL}\n${query}`,
               scope,
               includeSql: true,
            });
         }
         await tool("compile_model", {
            ...inModel,
            source: query,
            includeSql: true,
         });
      }
      await rest(`${PKG}/models/m.malloy/compile`, { scope: "package" });
      for (const page of ["report.malloy", "nb.malloynb"]) {
         await rest(`${PKG}/models/${page}/query`, { query: ANSWERED[0] });
      }

      const answered: Record<string, number> = {};
      for (const route of [
         "",
         "/status",
         "/build-plan",
         "/entities",
         "/models",
         "/models/m.malloy",
         "/models/m.malloy?include=modelInfo,sourceInfos",
         "/models/report.malloy",
         "/reports",
         "/reports/report.malloy",
         "/reports/nb.malloynb",
         "/materializations",
         "/connections/credible/schemas",
         "/connections/credible/schemas/extracts/tables",
         ...(environment === PUBLISHED
            ? [
                 "/versions/1.0.0",
                 "/versions/1.0.0/inputs",
                 "/versions/1.0.0/contract",
              ]
            : []),
      ]) {
         answered[route] = (await rest(`${PKG}${route}`)).status;
      }
      expect(Object.entries(answered).filter(([, s]) => s !== 200)).toEqual([]);
      // A watched reload reads the origin again.
      const reloads = !(originIsGone && environment === WATCHED);
      expect((await rest(`${PKG}?reload=true`)).status).toBe(
         reloads ? 200 : 424,
      );
      expect((await tool("reload_package", named)).isError).toBe(!reloads);
      if (environment === PUBLISHED) {
         await rest(`${PKG}/versions/1.0.0/checks`, {});
      }
      // The database's own tables, whatever the package calls its targets.
      const lakeRoute = `${PKG}/connections/credible`;
      await rest(`${lakeRoute}/schemas/main/tables/main.${TARGET}`);
      for (const route of ["sqlSource", "sqlQuery"]) {
         await rest(`${lakeRoute}/${route}`, {
            sqlStatement: `SELECT * FROM ${TARGET}`,
         });
      }

      const scopes = [{ environment, package: "told" }];
      const report = { ...named, path: "report.malloy" };
      for (const [name, args] of [
         ["get_status", {}],
         ["list_packages", {}],
         ["list_reports", named],
         ["show_report", report],
         ["show_report", { ...named, path: "nb.malloynb" }],
         ["report_api", { operation: "status" }],
         ["report_api", { ...named, operation: "listReports" }],
         ["report_api", { ...report, operation: "getReport" }],
         ["get_context", { scopes }],
         ["get_context", { scopes: [{ ...scopes[0], source: "by_table" }] }],
         [
            "get_context",
            {
               scopes,
               search_targets: [
                  { target_type: "dimension", search_text: "name" },
               ],
            },
         ],
         [
            "search_database_schema",
            {
               environmentName: environment,
               connectionName: "credible",
               description: "orders",
            },
         ],
      ] as const) {
         const { isError, text } = await tool(name, args);
         expect([name, isError, isError && text]).toEqual([name, false, false]);
      }
   }

   /** Ask everything, then hold all that was said so far to the rule. */
   async function expectNothingTold(originIsGone = false) {
      await rest("/status");
      for (const environment of [PUBLISHED, WATCHED]) {
         await askEverything(environment, originIsGone);
      }
      const isTold = (text: string) => AS_A_SCHEMA.test(text);
      /** Around the first place that has the name. */
      const near = (text: string) => {
         const at = text.search(AS_A_SCHEMA);
         return text.slice(Math.max(0, at - 200), at + 200);
      };
      expect(
         told
            .filter(([, answer]) => isTold(answer))
            .map(([asked, answer]) => [asked, near(answer)]),
      ).toEqual([]);
      expect(records().filter(isTold)).toEqual([]);
      expect(server!.output().split("\n").filter(isTold)).toEqual([]);
   }

   beforeAll(async () => {
      admin = new PostgresConnection({ name: "admin", connectionString: url! });
      await admin.runSQL(`CREATE DATABASE ${catalogDb}`);
      await admin.runSQL(`CREATE DATABASE ${originDb}`);
      const parsed = new URL(url!);
      const pg = {
         host: parsed.hostname,
         port: Number(parsed.port || 5432),
         userName: decodeURIComponent(parsed.username),
         password: decodeURIComponent(parsed.password),
      };
      parsed.pathname = `/${originDb}`;
      const origin = new PostgresConnection({
         name: "seed",
         connectionString: parsed.href,
      });
      await origin.runSQL(
         "CREATE TABLE public.orders (id bigint, name text, amount numeric(12,2))",
      );
      await origin.runSQL(
         "INSERT INTO public.orders VALUES (1, 'Acme', 10.00), (2, 'Globex', 20.00)",
      );
      await origin.close();
      const storage = { bucketUrl: `${lake.dir}/` };
      attach = `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${catalogDb} user=${pg.userName} password=${pg.password}' AS credible (DATA_PATH '${storage.bucketUrl}')`;
      await asHost("CREATE SCHEMA credible.extracts");
      const catalog = {
         postgresConnection: { ...pg, databaseName: catalogDb },
      };
      server = await spawnServer({
         config: {
            frozenConfig: false,
            environments: [PUBLISHED, WATCHED].map((name) => {
               return {
                  name,
                  packages: [{ name: "told", location: pkg.dir }],
                  connections: [
                     {
                        name: "pg",
                        type: "postgres",
                        postgresConnection: { ...pg, databaseName: originDb },
                     },
                     {
                        name: "credible",
                        type: "ducklake",
                        managed: true,
                        ducklakeConnection: { catalog, storage },
                     },
                  ],
                  storageDestinations: [
                     {
                        name: "credible",
                        type: "ducklake",
                        ducklakeConnection: {
                           catalog,
                           storage,
                           destinationSchema: "extracts",
                        },
                     },
                  ],
               };
            }),
         },
         env: { PUBLISHER_WATCH_ENVIRONMENTS: WATCHED },
      });
      await server.waitUntilServing(120_000);
      const status = JSON.parse((await rest("/status")).text) as {
         loadErrors?: unknown;
      };
      expect(status.loadErrors).toBeUndefined();
   }, 300_000);

   afterAll(async () => {
      await server?.stop();
      for (const db of [catalogDb, originDb]) {
         await admin
            ?.runSQL(`DROP DATABASE IF EXISTS ${db} WITH (FORCE)`)
            .catch(() => undefined);
      }
      await admin?.close().catch(() => undefined);
      pkg.cleanup();
      lake.cleanup();
   }, 60_000);

   it("serves the version from a save that holds the name", () => {
      const saves = path.join(
         server!.serverRoot,
         "publisher_data",
         ".compiled",
      );
      const holds = fs
         .readdirSync(saves, { withFileTypes: true })
         .filter((each) => each.isFile())
         .some((each) => {
            // A line that describes the save, then its text, compressed.
            const bytes = fs.readFileSync(path.join(saves, each.name));
            const text = zstdDecompressSync(
               bytes.subarray(bytes.indexOf("\n") + 1),
            );
            return text.includes(SAVED_TARGETS);
         });
      expect(holds).toBe(true);
   });

   it("looks for the name as an answer or the log would have it", () => {
      const path = savedTargetPath(TARGET);
      const said = JSON.stringify({ path });
      for (const text of [path, said, JSON.stringify({ said })]) {
         expect(text).toMatch(AS_A_SCHEMA);
      }
   });

   it("names an extract in a model's definition as its author does", async () => {
      const { text } = await rest(`${routeOf(PUBLISHED)}/models/m.malloy`);
      const { modelDef } = JSON.parse(text) as { modelDef: string };
      const { contents } = JSON.parse(modelDef);
      expect(contents.by_table.tablePath).toBe(`credible.${TARGET}`);
   });

   it("plans the extract that reads another extract", async () => {
      const { text } = await rest(`${routeOf(PUBLISHED)}/build-plan`);
      const { sources } = JSON.parse(text) as {
         sources: Record<string, { extract?: { target: string } }>;
      };
      expect(
         Object.values(sources).map(({ extract }) => extract?.target),
      ).toContain("credible.told_totals");
   });

   it("never says the name before the extract is built", async () => {
      for (const environment of [PUBLISHED, WATCHED]) {
         expect((await ask(environment, ANSWERED[0])).status).toBe(409);
         expect((await askTool(environment, ANSWERED[0])).isError).toBe(true);
      }
      await expectNothingTold();
   }, 300_000);

   it("never says the name once the extract answers, or where a query of it fails", async () => {
      for (const environment of [PUBLISHED, WATCHED]) {
         expect(await build(environment)).toMatchObject({
            status: "MANIFEST_FILE_READY",
         });
         for (const query of ANSWERED) {
            const { status, text } = await ask(environment, query);
            expect([query, status]).toEqual([query, 200]);
            expect(text).toMatch(/told_(orders|totals)__x/);
            expect((await askTool(environment, query)).isError).toBe(false);
         }
         for (const request of BY_NAME) {
            const { status } = await rest(
               `${routeOf(environment)}/models/m.malloy/query`,
               request,
            );
            expect([request, status]).toEqual([request, 200]);
         }
         for (const [why, query] of Object.entries(FAILS)) {
            const { status } = await ask(environment, query);
            expect([why, status >= 400]).toEqual([why, true]);
            const { isError } = await askTool(environment, query);
            expect([why, isError]).toEqual([why, true]);
         }
      }
      const before = records().length;
      await ask(PUBLISHED, ANSWERED[0]);
      await pollFor(
         async () => records().length,
         (count) => count > before,
         "the query left no access record",
         10_000,
      );
      await expectNothingTold();
   }, 300_000);

   it("never says the name where the copy is gone, or its build fails", async () => {
      const copies = await asHost(
         "SELECT schema_name || '.' || table_name AS name FROM duckdb_tables() WHERE database_name = 'credible' AND schema_name = 'extracts'",
      );
      expect(copies).not.toEqual([]);
      await asHost(
         ...copies.map(({ name }) => `DROP TABLE credible.${String(name)}`),
      );
      await admin.runSQL(`DROP DATABASE ${originDb} WITH (FORCE)`);
      for (const environment of [PUBLISHED, WATCHED]) {
         expect(
            (await ask(environment, ANSWERED[0])).status,
         ).toBeGreaterThanOrEqual(400);
         expect((await askTool(environment, ANSWERED[0])).isError).toBe(true);
         expect(await build(environment)).toMatchObject({ status: "FAILED" });
      }
      await expectNothingTold(true);
   }, 300_000);
});
