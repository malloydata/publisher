// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The logs store end to end, on a real server process: a query over REST and
// one over MCP are written to the store by the OpenTelemetry exporter, read
// back through the bundled `logs` package, and read again with SQL from the
// DuckDB file once the server has stopped (which also proves the shutdown
// flush). The oracle is the stored row, never a mock.

import { DuckDBInstance } from "@duckdb/node-api";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { afterEach, describe, expect, it } from "bun:test";
import fs from "fs";
import path from "path";
import {
   pollUntil,
   type SpawnedServer,
   spawnServer,
   tempDir,
   writeSourcePackage,
} from "../harness/spawn_server";

const ENV = "shop";
const PKG = "nums";
const REST_CALLER = "rest-caller";
const MCP_CALLER = "mcp-caller";

const cleanups: Array<() => void | Promise<void>> = [];
afterEach(async () => {
   for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

function source() {
   const pkg = writeSourcePackage(PKG, {
      "nums.malloy": [
         "##! experimental.givens",
         "given: REGION :: string is 'any'",
         'source: nums is duckdb.sql("SELECT 1 AS n UNION ALL SELECT 2") extend {',
         "  measure: c is count()",
         "}",
         "",
      ].join("\n"),
   });
   cleanups.push(pkg.cleanup);
   return pkg.dir;
}

function config(location: string, extraEnvironments: unknown[] = []) {
   return {
      frozenConfig: false,
      environments: [
         { name: ENV, packages: [{ name: PKG, location }], connections: [] },
         ...extraEnvironments,
      ],
   };
}

async function start(
   root: string,
   options: { config?: unknown; env?: Record<string, string> } = {},
): Promise<SpawnedServer> {
   const server = await spawnServer({
      serverRoot: root,
      config: options.config,
      env: {
         PUBLISHER_MCP_CONFIG_FILE_ENABLED: "false",
         // The store is off by default; these specs are about it.
         PUBLISHER_LOGS_ENABLED: "true",
         ...options.env,
      },
   });
   cleanups.push(() => server.stop());
   await server.waitUntilServing(120_000);
   return server;
}

/** SIGTERM, as an operator stops it: the graceful shutdown flushes the queue. */
async function stopGracefully(server: SpawnedServer): Promise<void> {
   server.proc.kill("SIGTERM");
   await server.waitForExit(60_000);
}

async function restQuery(
   server: SpawnedServer,
   env: string,
   pkg: string,
   model: string,
   query: string,
   headers: Record<string, string> = {},
) {
   const response = await fetch(
      `${server.baseUrl}/api/v0/environments/${env}/packages/${pkg}/models/${model}/query`,
      {
         method: "POST",
         headers: { "content-type": "application/json", ...headers },
         body: JSON.stringify({ query, compactJson: true }),
      },
   );
   const body = (await response.json()) as { result?: string };
   return {
      status: response.status,
      body,
      rows: body.result
         ? (JSON.parse(body.result) as Record<string, unknown>[])
         : [],
   };
}

/** Rows of `server.<table>`, read with SQL from the store's file. The server must be stopped. */
async function storedRows(root: string, sql: string) {
   const file = path.join(root, "publisher_data", "logs", "logs.duckdb");
   const instance = await DuckDBInstance.create(file, {
      access_mode: "READ_ONLY",
   });
   try {
      const connection = await instance.connect();
      const reader = await connection.runAndReadAll(sql);
      const rows = reader.getRowObjectsJson();
      connection.closeSync();
      return rows as Record<string, unknown>[];
   } finally {
      instance.closeSync();
   }
}

// Most cases read the store after a SIGTERM stop, which relies on the
// shutdown flush; a clean stop is SIGTERM, which Windows has no graceful form
// of (as the durability specs note).
describe.skipIf(process.platform === "win32")("logs store", () => {
   it("writes a REST and an MCP query and the tool call, reads them through logs.malloy, and keeps them through a graceful stop", async () => {
      const { dir: root, cleanup } = tempDir("logs-component-");
      cleanups.push(cleanup);
      const server = await start(root, { config: config(source()) });

      // The built-in environment and its package are served.
      const packages = await fetch(
         `${server.baseUrl}/api/v0/environments/logs/packages`,
      ).then((r) => r.json() as Promise<{ name: string }[]>);
      expect(packages.map((p) => p.name)).toEqual(["logs"]);

      const rest = await restQuery(
         server,
         ENV,
         PKG,
         "nums.malloy",
         "run: nums -> { aggregate: c }",
         { "x-publisher-caller": REST_CALLER },
      );
      expect(rest.status).toBe(200);

      const client = new Client({ name: "logs-component", version: "1.0" });
      await client.connect(
         new StreamableHTTPClientTransport(
            new URL(`http://127.0.0.1:${server.mcpPort}/mcp`),
            {
               requestInit: { headers: { "x-publisher-caller": MCP_CALLER } },
            },
         ),
      );
      cleanups.push(() => client.close());
      const answer = (await client.callTool({
         name: "execute_query",
         arguments: {
            environmentName: ENV,
            packageName: PKG,
            modelPath: "nums.malloy",
            query: "run: nums -> { aggregate: c }",
            givens: { REGION: "west" },
         },
         _meta: { "claudecode/toolUseId": "toolu_test_1" },
      })) as { isError?: boolean; content?: unknown };
      if (answer.isError)
         throw new Error(JSON.stringify(answer.content).slice(0, 3000));

      // Read back through the package. The exporter writes within ~2 s.
      const viaView = async () =>
         (
            await restQuery(
               server,
               "logs",
               "logs",
               "logs.malloy",
               `run: queries -> {
                  where: caller = '${REST_CALLER}' | '${MCP_CALLER}'
                  select: caller, environment, \`package\`, source_name, outcome, status, span_id, tool_call.tool, tool_call.client_tool_use_id
                  order_by: caller
               }`,
            )
         ).rows;
      let rows: Record<string, unknown>[] = [];
      // The query rows and the tool call's row are written as separate
      // events, so wait for both: two query rows, and the MCP one joined.
      const landed = await pollUntil(
         async () =>
            (rows = await viaView()).length === 2 &&
            rows.some((r) => r.caller === MCP_CALLER && r.tool != null),
         20_000,
         250,
      );
      expect(landed).toBe(true);
      const [mcpRow, restRow] = rows;
      expect(restRow).toMatchObject({
         caller: REST_CALLER,
         environment: ENV,
         package: PKG,
         source_name: "nums",
         outcome: "ok",
         status: 200,
         tool: null,
      });
      // The MCP query's row joins its tool call's row on span_id: the event
      // was written inside the tool's span.
      expect(mcpRow).toMatchObject({
         caller: MCP_CALLER,
         outcome: "ok",
         tool: "execute_query",
         client_tool_use_id: "toolu_test_1",
      });
      expect(typeof mcpRow.span_id).toBe("string");

      // A view of the package answers too.
      const byTool = await restQuery(
         server,
         "logs",
         "logs",
         "logs.malloy",
         "run: tool_calls -> by_tool",
      );
      expect(byTool.status).toBe(200);
      expect(byTool.rows.map((r) => r.tool)).toContain("execute_query");

      // The package's page is served, and the views it reads answer for
      // this call: its arguments, and the query row that shares its span.
      const page = await fetch(
         `${server.baseUrl}/environments/logs/packages/logs/index.html`,
      );
      expect(page.status).toBe(200);
      expect(await page.text()).toContain("./app.js");
      const call = await restQuery(
         server,
         "logs",
         "logs",
         "logs.malloy",
         `run: tool_calls -> call_detail + { where: span_id = '${mcpRow.span_id}' }`,
      );
      expect(call.rows).toHaveLength(1);
      expect(call.rows[0]).toMatchObject({
         tool: "execute_query",
         caller: MCP_CALLER,
      });
      expect(
         JSON.parse(String(call.rows[0].arguments)) as Record<string, unknown>,
      ).toMatchObject({
         modelPath: "nums.malloy",
         query: "run: nums -> { aggregate: c }",
         givens: { REGION: "?" },
      });
      const ran = await restQuery(
         server,
         "logs",
         "logs",
         "logs.malloy",
         `run: queries -> for_call + { where: tool_call.event_id = '${call.rows[0].event_id}' }`,
      );
      expect(ran.rows).toEqual([
         expect.objectContaining({
            source_name: "nums",
            outcome: "ok",
            answered_from: "live",
         }),
      ]);

      // Raw SQL on the logs connection is refused, at both scopes.
      for (const url of [
         `${server.baseUrl}/api/v0/environments/logs/connections/logs/sqlQuery`,
         `${server.baseUrl}/api/v0/environments/logs/packages/logs/connections/logs/sqlQuery`,
      ]) {
         const refused = await fetch(url, {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ sqlStatement: "SELECT 1" }),
         });
         expect(refused.status).toBe(403);
      }

      await stopGracefully(server);

      const queryRows = await storedRows(
         root,
         `SELECT caller, outcome, status, given_names, record, span_id, trace_id, server_id, origin
          FROM server.query WHERE caller IN ('${REST_CALLER}', '${MCP_CALLER}') ORDER BY caller`,
      );
      expect(queryRows.map((r) => r.caller)).toEqual([MCP_CALLER, REST_CALLER]);
      for (const row of queryRows) {
         expect(row.origin).toBe("local");
         expect(typeof row.server_id).toBe("string");
      }
      // An MCP query runs inside the tool's span. A REST query has a trace
      // id only when an HTTP span is active (instrumented start), so this
      // process's REST row is not checked for one.
      expect(String(queryRows[0].trace_id)).toMatch(/^[0-9a-f]{32}$/);
      const toolRows = await storedRows(
         root,
         `SELECT tool, outcome, caller, client_tool_use_id, arguments, arguments_clipped, span_id
          FROM server.tool_call WHERE caller = '${MCP_CALLER}'`,
      );
      expect(toolRows).toHaveLength(1);
      expect(toolRows[0]).toMatchObject({
         tool: "execute_query",
         outcome: "ok",
         client_tool_use_id: "toolu_test_1",
         arguments_clipped: false,
         span_id: queryRows[0].span_id,
      });
      // The given's value is not stored; its name is.
      const args = JSON.parse(String(toolRows[0].arguments));
      expect(args.givens).toEqual({ REGION: "?" });
      expect(args.query).toBe("run: nums -> { aggregate: c }");
   }, 300_000);

   it("sets the environment up again on the next boot without a second row, and keeps the store", async () => {
      const { dir: root, cleanup } = tempDir("logs-component-reboot-");
      cleanups.push(cleanup);
      const location = source();
      const first = await start(root, { config: config(location) });
      expect(
         (
            await restQuery(
               first,
               ENV,
               PKG,
               "nums.malloy",
               "run: nums -> { aggregate: c }",
               {
                  "x-publisher-caller": REST_CALLER,
               },
            )
         ).status,
      ).toBe(200);
      await stopGracefully(first);

      const second = await start(root, { config: config(location) });
      const environments = await fetch(
         `${second.baseUrl}/api/v0/environments`,
      ).then((r) => r.json() as Promise<{ name: string }[]>);
      expect(environments.map((e) => e.name).sort()).toEqual(["logs", ENV]);
      const kept = await restQuery(
         second,
         "logs",
         "logs",
         "logs.malloy",
         `run: queries -> { where: caller = '${REST_CALLER}'; aggregate: query_count }`,
      );
      expect(kept.rows).toEqual([{ query_count: 1 }]);
      await stopGracefully(second);

      const stored = await storedRows(
         root,
         "SELECT count(*)::INTEGER AS n FROM server.query WHERE caller IS NOT NULL",
      );
      expect(stored).toEqual([{ n: 1 }]);
      const meta = await storedRows(
         root,
         "SELECT key FROM main.logs_meta ORDER BY key",
      );
      expect(meta.map((r) => r.key)).toEqual([
         "compatible_with",
         "schema_version",
         "server_id",
      ]);
   }, 300_000);

   it("stores a refused query with its outcome and status, and no decision or source", async () => {
      const { dir: root, cleanup } = tempDir("logs-component-refused-");
      cleanups.push(cleanup);
      const server = await start(root, { config: config(source()) });
      // A query that does not parse is refused before any source is read, so
      // its access record carries outcome and status but no decision.
      const refused = await restQuery(
         server,
         ENV,
         PKG,
         "nums.malloy",
         "run: nums -> { aggregate: c is count(* }",
         { "x-publisher-caller": REST_CALLER },
      );
      expect(refused.status).toBe(400);
      // A query that did not answer was served from nowhere, not "live".
      let failed: Record<string, unknown>[] = [];
      const landed = await pollUntil(
         async () =>
            (failed = (
               await restQuery(
                  server,
                  "logs",
                  "logs",
                  "logs.malloy",
                  `run: queries -> { where: caller = '${REST_CALLER}'; select: outcome, answered_from }`,
               )
            ).rows).length === 1,
         20_000,
         250,
      );
      expect(landed).toBe(true);
      expect(failed).toEqual([{ outcome: "bad_request", answered_from: null }]);
      await stopGracefully(server);
      const stored = await storedRows(
         root,
         `SELECT outcome, status, decision FROM server.query WHERE caller = '${REST_CALLER}'`,
      );
      expect(stored).toEqual([
         { outcome: "bad_request", status: 400, decision: null },
      ]);
   }, 300_000);

   it("with the package off, serves no logs package and still writes the rows", async () => {
      const { dir: root, cleanup } = tempDir("logs-component-off-");
      cleanups.push(cleanup);
      const server = await start(root, {
         config: config(source()),
         env: { PUBLISHER_LOGS_PACKAGE_ENABLED: "false" },
      });
      const packages = await fetch(
         `${server.baseUrl}/api/v0/environments/logs/packages`,
      ).then((r) => r.json() as Promise<{ name: string }[]>);
      expect(packages).toEqual([]);
      const model = await fetch(
         `${server.baseUrl}/api/v0/environments/logs/packages/logs/models/logs.malloy`,
      );
      expect(model.status).toBe(404);
      expect(
         (
            await restQuery(
               server,
               ENV,
               PKG,
               "nums.malloy",
               "run: nums -> { aggregate: c }",
               {
                  "x-publisher-caller": REST_CALLER,
               },
            )
         ).status,
      ).toBe(200);
      await stopGracefully(server);
      const stored = await storedRows(
         root,
         `SELECT count(*)::INTEGER AS n FROM server.query WHERE caller = '${REST_CALLER}'`,
      );
      expect(stored).toEqual([{ n: 1 }]);
   }, 300_000);

   it("with the Docker image's setting, has no logs environment and opens no store", async () => {
      // The value the image ships, read from the Dockerfile, so the two cannot drift.
      const dockerfile = fs.readFileSync(
         path.join(import.meta.dir, "../../../../Dockerfile"),
         "utf8",
      );
      const shipped = /^ENV PUBLISHER_LOGS_ENABLED=(\S+)$/m.exec(
         dockerfile,
      )?.[1];
      expect(shipped).toBe("false");
      const { dir: root, cleanup } = tempDir("logs-component-disabled-");
      cleanups.push(cleanup);
      const server = await start(root, {
         config: config(source()),
         env: { PUBLISHER_LOGS_ENABLED: shipped as string },
      });
      const environments = await fetch(
         `${server.baseUrl}/api/v0/environments`,
      ).then((r) => r.json() as Promise<{ name: string }[]>);
      expect(environments.map((e) => e.name)).toEqual([ENV]);
      expect(
         (
            await restQuery(
               server,
               ENV,
               PKG,
               "nums.malloy",
               "run: nums -> { aggregate: c }",
            )
         ).status,
      ).toBe(200);
      await stopGracefully(server);
      expect(fs.existsSync(path.join(root, "publisher_data", "logs"))).toBe(
         false,
      );
   }, 300_000);

   it("lets a configured environment named logs win, stores nothing, and warns", async () => {
      const { dir: root, cleanup } = tempDir("logs-component-reserved-");
      cleanups.push(cleanup);
      const server = await start(root, {
         config: config(source(), [
            {
               name: "logs",
               packages: [{ name: PKG, location: source() }],
               connections: [],
            },
         ]),
      });
      const packages = await fetch(
         `${server.baseUrl}/api/v0/environments/logs/packages`,
      ).then((r) => r.json() as Promise<{ name: string }[]>);
      expect(packages.map((p) => p.name)).toEqual([PKG]);
      expect(server.output()).toContain(
         "publisher.config.json declares an environment named 'logs', so the built-in logs environment is off and no events are stored.",
      );
      // The configured environment is the user's: its connections are not refused.
      const sql = await fetch(
         `${server.baseUrl}/api/v0/environments/logs/packages/${PKG}/connections/duckdb/sqlQuery`,
         {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ sqlStatement: "SELECT 1 AS n" }),
         },
      );
      expect(sql.status).toBe(200);
      await stopGracefully(server);
      expect(
         fs.existsSync(
            path.join(root, "publisher_data", "logs", "logs.duckdb"),
         ),
      ).toBe(false);
   }, 300_000);

   it("keeps an environment named logs that was created over the API before the store was on", async () => {
      const { dir: root, cleanup } = tempDir("logs-component-user-");
      cleanups.push(cleanup);
      const first = await start(root, {
         config: config(source()),
         env: { PUBLISHER_LOGS_ENABLED: "false" },
      });
      const created = await fetch(`${first.baseUrl}/api/v0/environments`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({ name: "logs" }),
      });
      expect(created.status).toBeLessThan(300);
      const published = await fetch(
         `${first.baseUrl}/api/v0/environments/logs/packages`,
         {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ name: "logs", location: source() }),
         },
      );
      expect(published.status).toBeLessThan(300);
      await stopGracefully(first);

      const second = await start(root, { config: config(source()) });
      expect(second.output()).toContain(
         "an environment named 'logs' was created over the API, so the built-in logs environment is off",
      );
      // The user's package, not the bundled one: it serves `nums`, and the
      // built-in environment removed nothing and opened no store.
      const answered = await restQuery(
         second,
         "logs",
         "logs",
         "nums.malloy",
         "run: nums -> { aggregate: c }",
      );
      expect(answered.status).toBe(200);
      expect(answered.rows).toEqual([{ c: 2 }]);
      expect(
         fs.existsSync(
            path.join(root, "publisher_data", "logs", "logs.duckdb"),
         ),
      ).toBe(false);
      await stopGracefully(second);
   }, 300_000);

   it("restarted with logs off, skips the built-in row and reports no load error", async () => {
      const { dir: root, cleanup } = tempDir("logs-component-turned-off-");
      cleanups.push(cleanup);
      const location = source();
      await stopGracefully(await start(root, { config: config(location) }));
      const second = await start(root, {
         config: config(location),
         env: { PUBLISHER_LOGS_ENABLED: "false" },
      });
      const status = await fetch(`${second.baseUrl}/api/v0/status`).then(
         (r) => r.json() as Promise<{ loadErrors?: unknown[] }>,
      );
      expect(status.loadErrors).toBeUndefined();
      const ready = await fetch(
         `${second.baseUrl}/health/readiness?strict=true`,
      );
      expect(ready.status).toBe(200);
      const environments = await fetch(
         `${second.baseUrl}/api/v0/environments`,
      ).then((r) => r.json() as Promise<{ name: string }[]>);
      expect(environments.map((e) => e.name)).toEqual([ENV]);
      await stopGracefully(second);
      // The file an earlier boot wrote is kept.
      expect(
         fs.existsSync(
            path.join(root, "publisher_data", "logs", "logs.duckdb"),
         ),
      ).toBe(true);
   }, 300_000);

   it("loads a logs environment the config gains after a built-in boot, keeping the store's file", async () => {
      const { dir: root, cleanup } = tempDir("logs-component-config-later-");
      cleanups.push(cleanup);
      const location = source();
      await stopGracefully(await start(root, { config: config(location) }));
      const second = await start(root, {
         config: config(location, [
            {
               name: "logs",
               packages: [{ name: PKG, location: source() }],
               connections: [],
            },
         ]),
      });
      const packages = await fetch(
         `${second.baseUrl}/api/v0/environments/logs/packages`,
      ).then((r) => r.json() as Promise<{ name: string }[]>);
      expect(packages.map((p) => p.name)).toEqual([PKG]);
      const status = await fetch(`${second.baseUrl}/api/v0/status`).then(
         (r) => r.json() as Promise<{ loadErrors?: unknown[] }>,
      );
      expect(status.loadErrors).toBeUndefined();
      await stopGracefully(second);
      const logsDir = path.join(root, "publisher_data", "logs");
      expect(fs.existsSync(path.join(logsDir, "logs.duckdb"))).toBe(true);
      expect(fs.existsSync(path.join(logsDir, ".publisher-builtin"))).toBe(
         false,
      );
   }, 300_000);

   it("keeps a logs environment created over the API while the store is off, after an earlier boot had it on", async () => {
      const { dir: root, cleanup } = tempDir("logs-component-reclaimed-");
      cleanups.push(cleanup);
      const off = { PUBLISHER_LOGS_ENABLED: "false" };
      // An earlier boot with the store on marked publisher_data/logs.
      await stopGracefully(await start(root, { config: config(source()) }));
      const second = await start(root, { config: config(source()), env: off });
      const created = await fetch(`${second.baseUrl}/api/v0/environments`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({ name: "logs" }),
      });
      expect(created.status).toBeLessThan(300);
      const published = await fetch(
         `${second.baseUrl}/api/v0/environments/logs/packages`,
         {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ name: "logs", location: source() }),
         },
      );
      expect(published.status).toBeLessThan(300);
      await stopGracefully(second);
      expect(
         fs.existsSync(
            path.join(root, "publisher_data", "logs", ".publisher-builtin"),
         ),
      ).toBe(false);

      // The next boot restores it as the user's, not skipped as the server's.
      const third = await start(root, { config: config(source()), env: off });
      const answered = await restQuery(
         third,
         "logs",
         "logs",
         "nums.malloy",
         "run: nums -> { aggregate: c }",
      );
      expect(answered.status).toBe(200);
      expect(answered.rows).toEqual([{ c: 2 }]);
      await stopGracefully(third);
   }, 300_000);

   it("reads the config's environments after a boot that stored only the built-in one", async () => {
      const { dir: root, cleanup } = tempDir("logs-component-only-builtin-");
      cleanups.push(cleanup);
      await stopGracefully(
         await start(root, {
            config: { frozenConfig: false, environments: [] },
         }),
      );
      const second = await start(root, { config: config(source()) });
      const environments = await fetch(
         `${second.baseUrl}/api/v0/environments`,
      ).then((r) => r.json() as Promise<{ name: string }[]>);
      expect(environments.map((e) => e.name).sort()).toEqual(
         [ENV, "logs"].sort(),
      );
      await stopGracefully(second);
   }, 300_000);

   it("loads a configured logs environment whose replacement of the built-in row stopped part way", async () => {
      const { dir: root, cleanup } = tempDir("logs-component-interrupted-");
      cleanups.push(cleanup);
      const location = source();
      // The state a boot leaves when it deleted the built-in row and stopped
      // before storing the configured environment: other rows stored, no
      // `logs` row, and the built-in's marker still in its directory.
      await stopGracefully(
         await start(root, {
            config: config(location),
            env: { PUBLISHER_LOGS_ENABLED: "false" },
         }),
      );
      const logsDir = path.join(root, "publisher_data", "logs");
      fs.mkdirSync(logsDir, { recursive: true });
      fs.writeFileSync(path.join(logsDir, ".publisher-builtin"), "");

      const second = await start(root, {
         config: config(location, [
            {
               name: "logs",
               packages: [{ name: PKG, location: source() }],
               connections: [],
            },
         ]),
      });
      const packages = await fetch(
         `${second.baseUrl}/api/v0/environments/logs/packages`,
      ).then((r) => r.json() as Promise<{ name: string }[]>);
      expect(packages.map((p) => p.name)).toEqual([PKG]);
      await stopGracefully(second);
      expect(fs.existsSync(path.join(logsDir, ".publisher-builtin"))).toBe(
         false,
      );
   }, 300_000);

   it("leaves a stored logs environment whose directory is gone alone, and stores nothing", async () => {
      const { dir: root, cleanup } = tempDir("logs-component-no-dir-");
      cleanups.push(cleanup);
      const first = await start(root, {
         config: config(source()),
         env: { PUBLISHER_LOGS_ENABLED: "false" },
      });
      const created = await fetch(`${first.baseUrl}/api/v0/environments`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({ name: "logs" }),
      });
      expect(created.status).toBeLessThan(300);
      await stopGracefully(first);
      const logsDir = path.join(root, "publisher_data", "logs");
      fs.rmSync(logsDir, { recursive: true, force: true });

      // Nothing says whose the row was, so the built-in does not take it.
      const second = await start(root, { config: config(source()) });
      expect(second.output()).toContain(
         "its directory publisher_data/logs is gone, so Publisher cannot tell it was the built-in one",
      );
      await stopGracefully(second);
      expect(fs.existsSync(path.join(logsDir, "logs.duckdb"))).toBe(false);
   }, 300_000);

   it("rejects creating an environment named logs over the API", async () => {
      const { dir: root, cleanup } = tempDir("logs-component-api-");
      cleanups.push(cleanup);
      const server = await start(root, { config: config(source()) });
      const created = await fetch(`${server.baseUrl}/api/v0/environments`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({ name: "logs" }),
      });
      expect(created.status).toBe(403);
      const deleted = await fetch(
         `${server.baseUrl}/api/v0/environments/logs`,
         {
            method: "DELETE",
         },
      );
      expect(deleted.status).toBe(403);
   }, 300_000);
});
