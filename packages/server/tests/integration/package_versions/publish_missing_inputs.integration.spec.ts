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

/** A publish of `version`, which reads `gone.csv` too where it is not whole. */
const publish = (
   version: string,
   query: string,
   isWhole = false,
   api = `/api/v0/environments/${ENV_NAME}`,
) => {
   const location = path.join(root, version);
   if (!fs.existsSync(location)) {
      writePackageFiles(
         location,
         {
            "orders.csv": "id,amount\n1,10\n",
            "orders.malloy": `source: orders is duckdb.table('orders.csv')\n`,
            ...(isWhole
               ? {}
               : {
                    "gone.malloy": `source: gone is duckdb.table('gone.csv')\n`,
                 }),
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
   env = await startRestE2E();
   baseUrl = env.baseUrl;
   const created = await call("POST", "/api/v0/environments", {
      name: ENV_NAME,
      packages: [],
      connections: [],
   });
   expect(created.status).toBeLessThan(300);
}, 180_000);

afterAll(async () => {
   await fetch(`${baseUrl}/api/v0/environments/${ENV_NAME}`, {
      method: "DELETE",
   }).catch(() => undefined);
   await env?.stop();
   fs.rmSync(root, { recursive: true, force: true });
});

it("a publish that read every input has no list", async () => {
   const { status, json } = await publish("1.0.0", "?strict=false", true);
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
         false,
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
