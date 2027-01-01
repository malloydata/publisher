// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The search index's file, `publisher.db.derived`, over the life of a real
 * server: a restart pays a provider for nothing it already has, a file that
 * cannot be read costs a new index and never the start, and no value read
 * from a database outlives the package it was read for.
 */

import { DuckDBInstance } from "@duckdb/node-api";
import { afterAll, beforeAll, expect, it, setDefaultTimeout } from "bun:test";
import fs from "fs";
import http from "http";
import type { AddressInfo } from "net";
import path from "path";
import {
   pollUntil,
   tempDir,
   type SpawnedServer,
} from "../../harness/spawn_server";
import { boot, crash, get, post, settle, writeFiles } from "./helpers";

setDefaultTimeout(200_000);

const ENV = "env1";
const PKG = "shop";
const CITY = "Llanfairpwll";
const scratch = tempDir("search-index-file-");
const root = path.join(scratch.dir, "root");
const file = path.join(root, "publisher.db.derived");
let provider: http.Server;
let embedded: string[] = [];

beforeAll(async () => {
   fs.mkdirSync(root);
   provider = http.createServer((req, res) => {
      let body = "";
      req.on("data", (chunk) => (body += chunk));
      req.on("end", () => {
         const { input } = JSON.parse(body) as { input: string[] };
         embedded.push(...input);
         res.writeHead(200, { "Content-Type": "application/json" }).end(
            JSON.stringify({
               data: input.map((text, index) => ({
                  index,
                  embedding: [text.length, 1, text.charCodeAt(0)],
               })),
            }),
         );
      });
   });
   await new Promise<void>((r) => provider.listen(0, "127.0.0.1", r));
});
afterAll(async () => {
   await new Promise((r) => provider.close(r));
   scratch.cleanup();
});

/** Run `use` on a server over the root, then kill it: a crash is the harder stop. */
async function served(
   use: (server: SpawnedServer) => Promise<void>,
): Promise<string> {
   const port = (provider.address() as AddressInfo).port;
   const server = await boot(root, {
      env: {
         PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY: "test",
         PUBLISHER_RETRIEVAL_EMBEDDING_BASE_URL: `http://127.0.0.1:${port}/v1`,
         PUBLISHER_LOGS_ENABLED: "true",
      },
   });
   try {
      expect((await settle(server)).state).toBe("ready");
      await use(server);
      return server.output();
   } finally {
      if (!server.exited()) await crash(server);
      await server.stop();
   }
}

/** Ask for a package's index until it is ready. */
async function indexed(
   server: SpawnedServer,
   environment = ENV,
   pkg = PKG,
): Promise<void> {
   let last: unknown;
   const ready = await pollUntil(async () => {
      const reply = await get(
         server,
         `/api/v0/environments/${environment}/packages/${pkg}/embedding-index`,
      );
      last = reply;
      return reply.body.status === "ready";
   }, 60_000);
   if (!ready) throw new Error(`never ready: ${JSON.stringify(last)}`);
}

/** Run SQL on the index's file, with no server on it. */
async function sql(text: string): Promise<Record<string, unknown>[]> {
   const instance = await DuckDBInstance.create(file);
   const connection = await instance.connect();
   try {
      return (await connection.runAndReadAll(text)).getRowObjectsJS();
   } finally {
      connection.closeSync();
      instance.closeSync();
   }
}
const packagesStored = async () =>
   (
      await sql(
         "SELECT DISTINCT environment_name || '/' || package_name AS p FROM derived ORDER BY p",
      )
   ).map((r) => r.p);

const packageApi = `/api/v0/environments/${ENV}/packages`;

it("a restart, after a kill as well, has the index when it serves, and embeds nothing", async () => {
   const source = writeFiles(path.join(scratch.dir, "src"), {
      "publisher.json": JSON.stringify({ name: PKG, version: "1.0.0" }),
      "data/shops.csv": `id,city\n1,${CITY}\n`,
      "model.malloy": `#(doc) One row per shop.
source: shops is duckdb.table('data/shops.csv') extend {
  #(doc) City of the shop.
  #(index)
  dimension: town is city
  #(doc) Number of shops.
  measure: shop_count is count()
}
`,
   });
   await served(async (server) => {
      const created = await post(server, "/api/v0/environments", {
         name: ENV,
         packages: [],
         connections: [],
      });
      expect(created.status).toBeLessThan(300);
      const published = await post(server, packageApi, {
         name: PKG,
         location: source,
      });
      expect(published.status).toBeLessThan(300);
      await indexed(server);
      await indexed(server, "logs", "logs");
   });
   expect(embedded).toContain(CITY);
   expect(await packagesStored()).toEqual([`${ENV}/${PKG}`, "logs/logs"]);

   embedded = [];
   await served(async (server) => {
      // Once, not until: the load made the index before the package served.
      for (const [environment, pkg] of [
         [ENV, PKG],
         ["logs", "logs"],
      ]) {
         const index = await get(
            server,
            `/api/v0/environments/${environment}/packages/${pkg}/embedding-index`,
         );
         expect(index.body.status).toBe("ready");
      }
   });
   expect(embedded).toEqual([]);
});

it("keeps the rows of a package that does not load, and deletes those of one that nothing names", async () => {
   await sql(
      "INSERT INTO derived SELECT 'env1', 'gone', kind, key, payload, written_at FROM derived WHERE package_name = 'shop'",
   );
   const model = path.join(
      root,
      "publisher_data",
      ENV,
      PKG,
      "1.0.0",
      "model.malloy",
   );
   const text = fs.readFileSync(model, "utf8");
   fs.writeFileSync(model, "source: broken is\n");
   await served(async () => {});
   fs.writeFileSync(model, text);
   expect(await packagesStored()).toEqual([`${ENV}/${PKG}`, "logs/logs"]);
});

it("a file that is no database costs a new index, not the start", async () => {
   fs.writeFileSync(file, "not a database ".repeat(1000));
   embedded = [];
   const log = await served(async (server) => {
      await indexed(server);
      const live = await fetch(`${server.baseUrl}/health/liveness`);
      expect(live.status).toBe(200);
   });
   expect(log.split("derived_store_remade").length - 1).toBe(1);
   expect(embedded).toContain(CITY);
   expect(await packagesStored()).toContain(`${ENV}/${PKG}`);
});

it("a deleted package leaves no row", async () => {
   await served(async (server) => {
      const gone = await fetch(`${server.baseUrl}${packageApi}/${PKG}`, {
         method: "DELETE",
      });
      expect(gone.status).toBeLessThan(300);
   });
   expect(await packagesStored()).not.toContain(`${ENV}/${PKG}`);
});
