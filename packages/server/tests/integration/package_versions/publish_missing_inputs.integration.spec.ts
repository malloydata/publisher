// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

/**
 * `missingInputs` over HTTP: the answer to a publish lists the inputs that it
 * could not read, as the version's contract route does, and no other answer
 * does.
 */

import { afterAll, beforeAll, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { RestE2EEnv, startRestE2E } from "../../harness/rest_e2e";
import { installSettings } from "../../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../../src/test_helpers/temp_package";

const ENV_NAME = "publish-missing-inputs-env";
const PKG = "shop";
const MISSING = [
   {
      connectionName: "duckdb",
      handle: "gone.csv",
      reason: "table_unreadable",
   },
];

let env: (RestE2EEnv & { stop(): Promise<void> }) | undefined;
let baseUrl = "";
let root = "";
let restore: (() => void) | undefined;
/** Another Publisher, which `far` leads to. It refuses every token but `good`. */
let remote: ReturnType<typeof Bun.serve> | undefined;

/** `far`. Only an open connection tells its dialect. */
const far = (accessToken: string) => ({
   name: "far",
   type: "publisher",
   publisherConnection: {
      connectionUri: `http://127.0.0.1:${remote!.port}/api/v0/environments/o/connections/far`,
      accessToken,
   },
});

async function answerAsRemote(request: Request): Promise<Response> {
   if (request.headers.get("authorization") !== "Bearer good") {
      return Response.json({ code: 401, message: "no" }, { status: 401 });
   }
   const asked = new URL(request.url).pathname.split("/").at(-1);
   if (asked === "far") {
      const attributes = {
         dialectName: "duckdb",
         isPool: false,
         canPersist: false,
         canStream: false,
      };
      return Response.json({ name: "far", type: "duckdb", attributes });
   }
   if (asked === "sqlSource") {
      const { sqlStatement } = (await request.json()) as {
         sqlStatement: string;
      };
      if (sqlStatement.includes("nope")) {
         return Response.json({ code: 400, message: "no" }, { status: 400 });
      }
      const source = {
         type: "sql_select",
         name: "x",
         dialect: "duckdb",
         connection: "far",
         selectStr: sqlStatement,
         fields: [{ name: "id", type: "number", numberType: "integer" }],
      };
      return Response.json({ source: JSON.stringify(source) });
   }
   const data = JSON.stringify({ rows: [{ id: 2 }], totalRows: 1 });
   return Response.json({ data });
}

async function call(
   method: string,
   url: string,
   body?: unknown,
): Promise<{ status: number; json: Record<string, unknown> }> {
   const res = await fetch(`${baseUrl}${url}`, {
      method,
      headers: { "content-type": "application/json" },
      ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
   });
   const text = await res.text();
   return { status: res.status, json: text ? JSON.parse(text) : {} };
}

const GONE = { "gone.malloy": `source: gone is duckdb.table('gone.csv')\n` };
const FAR = { "far.malloy": `source: there is far.sql('SELECT 2 AS id')\n` };

/** A publish of `version`, with the files `more` beside one that nothing is wrong with. */
const publish = (
   version: string,
   query: string,
   more: Record<string, string> = GONE,
   api = `/api/v0/environments/${ENV_NAME}`,
) => {
   const location = path.join(root, version);
   if (!fs.existsSync(location)) {
      writePackageFiles(
         location,
         {
            "orders.csv": "id,amount\n1,10\n",
            "orders.malloy": `source: orders is duckdb.table('orders.csv')\n`,
            ...more,
         },
         { manifest: { name: PKG, version } },
      );
   }
   return call("POST", `${api}/packages${query}`, { name: PKG, location });
};

beforeAll(async () => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "publish-missing-inputs-")),
   );
   ({ restore } = installSettings({
      env: { PUBLISHER_ALLOW_PROXY_CONNECTIONS: "true" },
   }));
   remote = Bun.serve({
      port: 0,
      hostname: "127.0.0.1",
      fetch: answerAsRemote,
   });
   env = await startRestE2E();
   baseUrl = env.baseUrl;
   const created = await call("POST", "/api/v0/environments", {
      name: ENV_NAME,
      packages: [],
      connections: [far("refused")],
   });
   expect(created.status).toBeLessThan(300);
}, 180_000);

afterAll(async () => {
   await fetch(`${baseUrl}/api/v0/environments/${ENV_NAME}`, {
      method: "DELETE",
   }).catch(() => undefined);
   await env?.stop();
   await remote?.stop(true);
   restore?.();
   fs.rmSync(root, { recursive: true, force: true });
});

it("a publish that read every input has no list", async () => {
   const { status, json } = await publish("1.0.0", "?strict=false", {});
   expect(status).toBe(200);
   expect(json).not.toHaveProperty("missingInputs");
}, 180_000);

it("a publish that could not read one lists it, on either route, and so does the same publish again", async () => {
   for (const api of [
      `/api/v0/environments/${ENV_NAME}`,
      `/api/v0/environments/${ENV_NAME}`,
      `/api/v0/projects/${ENV_NAME}`,
   ]) {
      const { status, json } = await publish(
         "2.0.0",
         "?strict=false",
         GONE,
         api,
      );
      expect(status).toBe(200);
      expect(json.missingInputs).toEqual(MISSING);
   }
   const contract = await call(
      "GET",
      `/api/v0/environments/${ENV_NAME}/packages/${PKG}/versions/2.0.0/contract`,
   );
   expect(contract.status).toBe(404);
   expect(contract.json.missingInputs).toEqual(MISSING);
}, 180_000);

it("no dry run, read or reload has the list", async () => {
   const at = `/api/v0/environments/${ENV_NAME}/packages/${PKG}`;
   const answers = [
      await publish("3.0.0", "?strict=false&dryRun=true"),
      await call("GET", `${at}?versionId=2.0.0`),
      await call("GET", `${at}?versionId=2.0.0&reload=true`),
   ];
   for (const { status, json } of answers) {
      expect(status).toBe(200);
      expect(json).not.toHaveProperty("missingInputs");
   }
}, 180_000);

/** What the contract route answers of `version`. */
const contractOf = (version: string) =>
   call(
      "GET",
      `/api/v0/environments/${ENV_NAME}/packages/${PKG}/versions/${version}/contract`,
   );
const NOT_OPENED = {
   connectionName: "far",
   handle: "connection:",
   reason: "not_finished",
};

it("a publish whose connection did not open lists the connection once, as the contract route does", async () => {
   const more = `source: more is far.sql('SELECT 3 AS id')\n`;
   const { status, json } = await publish("4.0.0", "?strict=false", {
      ...FAR,
      "more.malloy": more,
   });
   expect(status).toBe(200);
   expect(json.missingInputs).toEqual([NOT_OPENED]);
   const contract = await contractOf("4.0.0");
   expect(contract.status).toBe(404);
   expect(contract.json.missingInputs).toEqual([NOT_OPENED]);
}, 180_000);

it("lists it beside a table that could not be read, until it opens", async () => {
   const both = [...MISSING, NOT_OPENED];
   const { json } = await publish("5.0.0", "?strict=false", {
      ...FAR,
      ...GONE,
   });
   expect(json.missingInputs).toEqual(both);
   expect((await contractOf("5.0.0")).json.missingInputs).toEqual(both);

   const edited = await call("PATCH", `/api/v0/environments/${ENV_NAME}`, {
      name: ENV_NAME,
      connections: [far("good")],
   });
   expect(edited.status).toBe(200);
   // It is read again when a query names the version, at a reload and at a check.
   await call(
      "GET",
      `/api/v0/environments/${ENV_NAME}/packages/${PKG}?versionId=5.0.0&reload=true`,
   );
   expect((await contractOf("5.0.0")).json.missingInputs).toEqual(MISSING);
   const again = await publish("5.0.0", "?strict=false");
   expect(again.status).toBe(200);
   expect(again.json.missingInputs).toEqual(MISSING);
}, 180_000);

const connect = async (...connections: object[]) => {
   const { status } = await call("PATCH", `/api/v0/environments/${ENV_NAME}`, {
      name: ENV_NAME,
      connections,
   });
   expect(status).toBe(200);
};
const reload = (version: string, more = "") =>
   call(
      "GET",
      `/api/v0/environments/${ENV_NAME}/packages/${PKG}?versionId=${version}&reload=true${more}`,
   );

it("lists the SQL text of a connection that opened, once its database refuses that", async () => {
   await connect(far("refused"));
   const { json } = await publish("6.0.0", "?strict=false", {
      "far.malloy": `source: there is far.sql('SELECT nope AS id')\n`,
   });
   expect(json.missingInputs).toEqual([NOT_OPENED]);
   await connect(far("good"));
   await reload("6.0.0");
   const refused = [
      { connectionName: "far", handle: "sql:", reason: "sql_refused" },
   ];
   expect((await contractOf("6.0.0")).json.missingInputs).toEqual(refused);
   const again = await publish("6.0.0", "?strict=false");
   expect(again.json.missingInputs).toEqual(refused);
}, 180_000);

it("changes no status, no reason and no severity for a database that is not reached", async () => {
   await connect({
      name: "pg",
      type: "postgres",
      postgresConnection: {
         host: "127.0.0.1",
         port: 1,
         userName: "u",
         password: "p",
         databaseName: "d",
      },
   });
   const more = {
      "pg.malloy": `source: away is pg.table('public.orders')\n`,
   };
   expect(await publish("7.0.0", "", more)).toMatchObject({
      status: 503,
      json: { reason: "DATABASE_BUSY" },
   });
   const { status, json } = await publish("7.0.0", "?strict=false", more);
   expect(status).toBe(200);
   expect((await reload("7.0.0")).status).toBe(200);
   const strict = await reload("7.0.0", "&strict=true");
   expect(strict).toMatchObject({
      status: 424,
      json: {
         reason: "INPUTS_REFUSED",
         inputFindings: [{ severity: "error" }],
      },
   });
   const query = await call(
      "POST",
      `/api/v0/environments/${ENV_NAME}/packages/${PKG}/models/pg.malloy/query`,
      { query: "run: away -> { select: id }", versionId: "7.0.0" },
   );
   expect(query).toMatchObject({
      status: 503,
      json: { reason: "UNAVAILABLE", retry: "same_target" },
   });
   expect((await contractOf("7.0.0")).status).toBe(404);
   // From 0.33.0, these two alone say that the read did not finish.
   expect(strict.json.inputFindings).toMatchObject([
      { code: "load-check-incomplete" },
   ]);
   expect(json.missingInputs).toEqual([
      { connectionName: "pg", handle: "public.orders", reason: "not_finished" },
   ]);
}, 180_000);
