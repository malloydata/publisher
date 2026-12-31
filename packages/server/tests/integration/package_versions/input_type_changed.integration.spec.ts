// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

/**
 * `load-input-type-changed` over HTTP: a publish's answer warns of an input
 * column with another type than in the version published last before it, and no
 * other answer does.
 */

import { afterAll, beforeAll, expect, it, spyOn } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { RestE2EEnv, startRestE2E } from "../../harness/rest_e2e";
import { VersionRepository } from "../../../src/storage/duckdb/VersionRepository";
import { writePackageFiles } from "../../../src/test_helpers/temp_package";

const ENV_NAME = "input-type-changed-env";
const PKG = "shop";
const NUMBERS = "id,amount\n1,10\n2,20\n";
const TEXTS = "id,amount\n1,ten\n2,twenty\n";

let env: (RestE2EEnv & { stop(): Promise<void> }) | undefined;
let baseUrl = "";
let root = "";

interface Answer {
   status: number;
   json: { warnings?: { code?: string; subject?: string; message: string }[] };
}

async function call(
   method: string,
   url: string,
   body?: unknown,
): Promise<Answer> {
   const res = await fetch(`${baseUrl}${url}`, {
      method,
      headers: { "content-type": "application/json" },
      ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
   });
   const text = await res.text();
   return { status: res.status, json: text ? JSON.parse(text) : {} };
}

const changesIn = ({ status, json }: Answer) => {
   expect(status).toBe(200);
   return (json.warnings ?? [])
      .filter(({ code }) => code === "load-input-type-changed")
      .map(({ subject, message }) => ({ subject, message }));
};

/** Its publish, whose files are written once. */
async function publish(
   version: string,
   orders: string,
   api = `/api/v0/environments/${ENV_NAME}`,
) {
   const location = path.join(root, version);
   if (!fs.existsSync(location)) {
      writePackageFiles(
         location,
         {
            "orders.csv": orders,
            "model.malloy": `source: orders is duckdb.table('orders.csv')\n`,
         },
         { manifest: { name: PKG, version } },
      );
   }
   return changesIn(
      await call("POST", `${api}/packages`, { name: PKG, location }),
   );
}

beforeAll(async () => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "input-type-changed-")),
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

it("a publish answers it beside the version published last, whatever its number", async () => {
   const changed = (before: string, types: string) => [
      {
         subject: "orders.csv",
         message: expect.stringMatching(
            new RegExp(`in version ${before}, .*"amount" \\(${types}\\)\\.`),
         ),
      },
   ];
   expect(await publish("2.0.0", NUMBERS)).toEqual([]);
   expect(await publish("2.1.0", NUMBERS)).toEqual([]);
   const toText = changed("2.1.0", "BIGINT, now VARCHAR");
   expect(await publish("1.5.0", TEXTS)).toEqual(toText);
   // Beside 1.5.0, which was published last, not 2.1.0, which is higher.
   expect(await publish("3.0.0", NUMBERS)).toEqual(
      changed("1.5.0", "VARCHAR, now BIGINT"),
   );
   // The same publish again answers the same, on either route.
   expect(await publish("1.5.0", TEXTS)).toEqual(toText);
   expect(
      await publish("1.5.0", TEXTS, `/api/v0/projects/${ENV_NAME}`),
   ).toEqual(toText);
}, 180_000);

it("a comparison that fails does not fail the publish", async () => {
   const before = spyOn(
      VersionRepository.prototype,
      "getBefore",
   ).mockRejectedValue(new Error("the store is busy"));
   try {
      expect(await publish("4.0.0", TEXTS)).toEqual([]);
      expect(before).toHaveBeenCalled();
   } finally {
      before.mockRestore();
   }
   expect(await publish("4.0.0", TEXTS)).toHaveLength(1);
}, 180_000);

it("no other answer has it", async () => {
   const at = `/api/v0/environments/${ENV_NAME}/packages/${PKG}`;
   for (const url of [
      `${at}?versionId=1.5.0`,
      `${at}?versionId=1.5.0&reload=true`,
      at,
   ]) {
      expect(changesIn(await call("GET", url))).toEqual([]);
   }
}, 180_000);
