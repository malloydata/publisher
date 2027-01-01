// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

/**
 * A package reads a table that is not there. The answer to its strict publish, and
 * to the dry run, says which file reads it. The other answers asked here, the access
 * records and the log's warnings tell of the table as they did before.
 */

import { afterAll, beforeAll, expect, it } from "bun:test";
import {
   spawnServer,
   type SpawnedServer,
   writeSourcePackage,
} from "../../harness/spawn_server";

const FILE = "more.malloy";
/** The words that the answer to a publish adds. */
const ADDED = `which ${FILE} reads`;
const TABLE = 'Table "no_such_table" on connection shop';
const NAMED = `${TABLE}, ${ADDED}, is gone or could not be read.`;

const shop = (setupSQL: string) => ({
   name: "shop",
   type: "duckdb",
   duckdbConnection: { setupSQL },
});

let server: SpawnedServer;
let source: { dir: string; cleanup: () => void };

const environmentOf = (name: string) => ({
   name,
   packages: [{ name: "pkg", location: source.dir }],
   connections: [shop("SELECT 1")],
});

beforeAll(async () => {
   source = writeSourcePackage("pkg", {
      "good.malloy": 'source: ok is shop.sql("SELECT 1 AS a")\n',
      [FILE]: "source: part is shop.table('no_such_table')\n",
   });
   server = await spawnServer({
      config: { frozenConfig: false, environments: [environmentOf("first")] },
      env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true", LOG_LEVEL: undefined },
   });
   await server.waitUntilServing();
}, 180_000);

afterAll(async () => {
   await server?.stop();
   source?.cleanup();
});

interface Answer {
   status: number;
   text: string;
}

async function ask(
   url: string,
   method = "GET",
   body?: unknown,
   headers: Record<string, string> = {},
): Promise<Answer> {
   const answer = await fetch(url, {
      method,
      headers: { "content-type": "application/json", ...headers },
      ...(body !== undefined && { body: JSON.stringify(body) }),
      signal: AbortSignal.timeout(60_000),
   });
   return { status: answer.status, text: await answer.text() };
}

const api = (route: string, method?: string, body?: unknown) =>
   ask(`${server.baseUrl}/api/v0${route}`, method, body);

const tool = (name: string, args: object) =>
   ask(
      `http://127.0.0.1:${server.mcpPort}/mcp`,
      "POST",
      {
         jsonrpc: "2.0",
         id: 1,
         method: "tools/call",
         params: { name, arguments: args },
      },
      { accept: "application/json, text/event-stream" },
   );

/** What each route and tool that tells of the package answers, by its name. */
async function told(environment: string): Promise<Record<string, Answer>> {
   const env = `/environments/${environment}`;
   const pkg = `${env}/packages/pkg`;
   const scopes = [{ environment, package: "pkg" }];
   const names = { environmentName: environment, packageName: "pkg" };
   const asked: Record<string, () => Promise<Answer>> = {
      "the package, loaded again": () => api(`${pkg}?reload=true`),
      reload_package: () => tool("reload_package", names),
      status: () => api("/status"),
      "status, with what loads": () => api("/status?includeLoading=true"),
      get_status: () => tool("get_status", {}),
      "strict readiness": () =>
         ask(`${server.baseUrl}/health/readiness?strict=true`),
      environments: () => api("/environments"),
      environment: () => api(env),
      packages: () => api(`${env}/packages`),
      list_packages: () => tool("list_packages", {}),
      package: () => api(pkg),
      "the package's status": () => api(`${pkg}/status`),
      versions: () => api(`${pkg}/versions`),
      "the version": () => api(`${pkg}/versions/1.0.0`),
      "the version's inputs": () => api(`${pkg}/versions/1.0.0/inputs`),
      "the version's contract": () => api(`${pkg}/versions/1.0.0/contract`),
      models: () => api(`${pkg}/models`),
      model: () => api(`${pkg}/models/good.malloy`),
      entities: () => api(`${pkg}/entities`),
      classification: () => api(`${pkg}/classification`),
      reports: () => api(`${pkg}/reports`),
      list_reports: () => tool("list_reports", names),
      "build plan": () => api(`${pkg}/build-plan`),
      query: () =>
         api(`${pkg}/models/good.malloy/query`, "POST", {
            query: "run: ok -> { aggregate: n is count() }",
            compactJson: true,
         }),
      execute_query: () =>
         tool("execute_query", {
            ...names,
            modelPath: "good.malloy",
            query: "run: ok -> { aggregate: n is count() }",
         }),
      "get_context, scoped": () => tool("get_context", { scopes }),
      "get_context, searched": () =>
         tool("get_context", {
            scopes,
            search_targets: [{ target_type: "source", search_text: "part" }],
         }),
   };
   const answers: Record<string, Answer> = {};
   for (const [which, run] of Object.entries(asked))
      answers[which] = await run();
   return answers;
}

/** A line of the log at `warn` or above, its level colored or not. */
const WARNS = /^\W*(\d+m)?(warn|error)\b/;

/**
 * The answers, the access records and the log's lines at `warn` or above that say
 * which file reads the table.
 */
async function naming(environment: string) {
   const answers = await told(environment);
   const lines = server.output().split("\n");
   return {
      answers,
      names: Object.keys(answers).filter((which) =>
         answers[which]!.text.includes(ADDED),
      ),
      records: lines.filter(
         (line) => line.includes("Access record") && line.includes(ADDED),
      ),
      lines: lines.filter((line) => WARNS.test(line) && line.includes(ADDED)),
   };
}

/** The refusal is told as before. */
async function expectRefusedAsBefore(environment: string) {
   const { answers, ...found } = await naming(environment);
   expect(found).toEqual({ names: [], records: [], lines: [] });
   for (const which of ["package", "model", "reports", "build plan", "query"]) {
      const { status, text } = answers[which]!;
      expect({ which, status }).toEqual({ which, status: 424 });
      expect(JSON.parse(text).message).toContain(
         `${TABLE} is gone or could not be read.`,
      );
   }
   for (const which of ["status", "get_status"]) {
      expect(answers[which]!.text).toContain("no_such_table");
   }
   expect(answers["strict readiness"]!.status).toBe(503);
}

/** It is served, and its missing table is told as before. */
async function expectServedAsBefore(environment: string) {
   const { answers, ...found } = await naming(environment);
   expect(found).toEqual({ names: [], records: [], lines: [] });
   for (const which of ["package", "model", "query"]) {
      const { status } = answers[which]!;
      expect({ which, status }).toEqual({ which, status: 200 });
   }
}

const publish = (environment: string, query: string) =>
   api(`/environments/${environment}/packages${query}`, "POST", {
      name: "pkg",
      location: source.dir,
   });

it("says which file reads a missing table in the answer to the publish and to its dry run", async () => {
   await expectRefusedAsBefore("first");

   const posted = await api("/environments", "POST", environmentOf("second"));
   expect({
      status: posted.status,
      names: posted.text.includes(ADDED),
   }).toEqual({ status: 200, names: false });
   await expectServedAsBefore("second");
   const patched = await api("/environments/second", "PATCH", {
      name: "second",
      connections: [shop("SELECT 2")],
      packages: [{ name: "pkg", location: source.dir }],
   });
   expect({
      status: patched.status,
      names: patched.text.includes(ADDED),
   }).toEqual({ status: 200, names: false });
   await expectServedAsBefore("second");

   for (const environment of ["first", "second"]) {
      for (const query of ["?strict=true&dryRun=true", "?strict=true"]) {
         const { status, text } = await publish(environment, query);
         expect(status).toBe(424);
         const { message, inputFindings } = JSON.parse(text);
         expect(message).toContain(NAMED);
         expect(inputFindings).toMatchObject([{ message: NAMED }]);
         await expectRefusedAsBefore("first");
         await expectServedAsBefore("second");
      }
   }
}, 300_000);

it("adds nothing to the other answers once the version is accepted", async () => {
   const { status } = await publish("first", "?strict=false");
   expect(status).toBe(200);
   await expectServedAsBefore("first");
}, 120_000);
