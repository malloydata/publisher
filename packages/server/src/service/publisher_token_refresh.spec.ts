// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `publisher` proxy with a `tokenCommand`, end to end against a fake remote
 * Publisher that accepts one token at a time. When the remote starts
 * rejecting the token the proxy holds, the next query and the next
 * introspection each get a 401, run the command for a fresh token, and retry
 * once. A remote that rejects the fresh token too fails with the typed error.
 */

import { PublisherAuthError } from "@malloydata/db-publisher";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs";
import http from "http";
import type { AddressInfo } from "net";
import os from "os";
import path from "path";
import { installSettings } from "../test_helpers/settings_env";
import { buildEnvironmentMalloyConfig } from "./connection";
import { validateStorageDestinations } from "./connection_config";
import { PUBLISHER } from "./dialects/publisher";

const PROJECT = "p";
const NAME = "warehouse";

/** A remote Publisher that answers only requests bearing `accepted.token`. */
function remotePublisher(accepted: { token: string }, seen: string[]) {
   return http.createServer((req, res) => {
      const auth = req.headers.authorization ?? "";
      seen.push(`${req.method} ${req.url} ${auth}`);
      res.setHeader("content-type", "application/json");
      if (auth !== `Bearer ${accepted.token}`) {
         req.resume();
         res.statusCode = 401;
         res.end(JSON.stringify({ message: "token rejected" }));
         return;
      }
      const base = `/api/v0/projects/${PROJECT}/connections/${NAME}`;
      if (req.method === "GET" && req.url === base) {
         res.end(
            JSON.stringify({
               name: NAME,
               type: "duckdb",
               attributes: {
                  dialectName: "duckdb",
                  isPool: false,
                  canPersist: false,
                  canStream: false,
               },
            }),
         );
         return;
      }
      if (req.method === "POST" && req.url === "/api/v0/connections/test") {
         req.resume();
         res.end(JSON.stringify({ status: "ok" }));
         return;
      }
      if (req.method === "POST" && req.url === `${base}/sqlQuery`) {
         req.resume();
         res.end(
            JSON.stringify({
               data: JSON.stringify({ rows: [{ one: 1 }], totalRows: 1 }),
            }),
         );
         return;
      }
      if (req.method === "GET" && req.url === `${base}/schemas`) {
         res.end(JSON.stringify([{ name: "main", isHidden: false }]));
         return;
      }
      res.statusCode = 404;
      res.end("{}");
   });
}

describe("a publisher proxy whose token comes from a command", () => {
   const accepted = { token: "token-a" };
   const seen: string[] = [];
   let server: http.Server;
   let dir: string;
   let tokenFile: string;
   let counter: string;
   let restore: () => void;
   let config: ReturnType<typeof buildEnvironmentMalloyConfig>;
   let apiConnection: Parameters<typeof PUBLISHER.introspector.schemas>[0];

   const runs = () => Number(fs.readFileSync(counter, "utf8"));
   /** The token the command prints from now on. */
   const issue = (token: string) => fs.writeFileSync(tokenFile, token);

   beforeAll(async () => {
      restore = installSettings({
         env: { PUBLISHER_ALLOW_PROXY_CONNECTIONS: "true" },
      }).restore;
      server = remotePublisher(accepted, seen);
      await new Promise<void>((resolve) =>
         server.listen(0, "127.0.0.1", resolve),
      );
      const { port } = server.address() as AddressInfo;

      dir = fs.mkdtempSync(path.join(os.tmpdir(), "proxy-token-command-"));
      tokenFile = path.join(dir, "token");
      counter = path.join(dir, "runs");
      const script = path.join(dir, "token.js");
      // Prints whatever token the test last issued, and counts its runs.
      fs.writeFileSync(
         script,
         `
const fs = require("fs");
const [tokenFile, counter] = process.argv.slice(2);
const runs = (fs.existsSync(counter) ? Number(fs.readFileSync(counter, "utf8")) : 0) + 1;
fs.writeFileSync(counter, String(runs));
process.stdout.write(fs.readFileSync(tokenFile, "utf8") + "\\n");
`,
      );
      issue("token-a");

      apiConnection = {
         name: NAME,
         type: "publisher",
         publisherConnection: {
            connectionUri: `http://127.0.0.1:${port}/api/v0/projects/${PROJECT}/connections/${NAME}`,
            tokenCommand: [process.execPath, script, tokenFile, counter],
         },
      };
      config = buildEnvironmentMalloyConfig([apiConnection], dir);
   });

   afterAll(async () => {
      await config?.releaseConnections().catch(() => {});
      await new Promise<void>((resolve) => server.close(() => resolve()));
      fs.rmSync(dir, { recursive: true, force: true });
      restore();
   });

   it("connects with the command's token, running it once", async () => {
      const connection =
         await config.malloyConfig.connections.lookupConnection(NAME);
      const result = await connection.runSQL("SELECT 1 AS one");
      expect(result.rows).toEqual([{ one: 1 }]);
      // getConnection, the connection test and the query share one token.
      expect(runs()).toBe(1);
   });

   it("refreshes and retries a query the remote rejects with 401", async () => {
      accepted.token = "token-b";
      issue("token-b");
      seen.length = 0;

      const connection =
         await config.malloyConfig.connections.lookupConnection(NAME);
      const result = await connection.runSQL("SELECT 1 AS one");

      expect(result.rows).toEqual([{ one: 1 }]);
      expect(runs()).toBe(2);
      expect(seen).toEqual([
         `POST /api/v0/projects/${PROJECT}/connections/${NAME}/sqlQuery Bearer token-a`,
         `POST /api/v0/projects/${PROJECT}/connections/${NAME}/sqlQuery Bearer token-b`,
      ]);
   });

   it("refreshes and retries an introspection the remote rejects with 401, sharing the query path's token", async () => {
      // The query path already holds token-b, so introspection needs no run.
      seen.length = 0;
      const schemas = await PUBLISHER.introspector.schemas(
         apiConnection,
         {} as never,
      );
      expect(schemas).toEqual([{ name: "main", isHidden: false }]);
      expect(runs()).toBe(2);

      accepted.token = "token-c";
      issue("token-c");
      seen.length = 0;
      const again = await PUBLISHER.introspector.schemas(
         apiConnection,
         {} as never,
      );

      expect(again).toEqual([{ name: "main", isHidden: false }]);
      expect(runs()).toBe(3);
      expect(seen).toEqual([
         `GET /api/v0/projects/${PROJECT}/connections/${NAME}/schemas Bearer token-b`,
         `GET /api/v0/projects/${PROJECT}/connections/${NAME}/schemas Bearer token-c`,
      ]);
   });

   it("fails with PublisherAuthError when the remote rejects the fresh token too", async () => {
      accepted.token = "token-d";
      issue("token-not-accepted");

      const connection =
         await config.malloyConfig.connections.lookupConnection(NAME);
      await expect(connection.runSQL("SELECT 1 AS one")).rejects.toThrow(
         "The remote Publisher rejected the access token (401)",
      );
      await expect(
         PUBLISHER.introspector.schemas(apiConnection, {} as never),
      ).rejects.toBeInstanceOf(PublisherAuthError);
   });
});

/**
 * A `publisher` storage destination (the host's lake, accepted under
 * simulated materialization) carries its token the same way. No code in this
 * release sends a request to one; whatever reads its tables goes through the
 * same introspector, so this pins that a validated entry refreshes too.
 */
describe("a publisher storage destination whose token comes from a command", () => {
   const accepted = { token: "lake-a" };
   const seen: string[] = [];
   let server: http.Server;
   let dir: string;
   let tokenFile: string;
   let counter: string;
   let restore: () => void;

   beforeAll(async () => {
      restore = installSettings({
         env: {
            PUBLISHER_ALLOW_PROXY_CONNECTIONS: "true",
            PUBLISHER_MATERIALIZE_SIMULATE: "true",
         },
      }).restore;
      server = remotePublisher(accepted, seen);
      await new Promise<void>((resolve) =>
         server.listen(0, "127.0.0.1", resolve),
      );
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "proxy-destination-token-"));
      tokenFile = path.join(dir, "token");
      counter = path.join(dir, "runs");
      fs.writeFileSync(
         path.join(dir, "token.js"),
         `
const fs = require("fs");
const [tokenFile, counter] = process.argv.slice(2);
const runs = (fs.existsSync(counter) ? Number(fs.readFileSync(counter, "utf8")) : 0) + 1;
fs.writeFileSync(counter, String(runs));
process.stdout.write(fs.readFileSync(tokenFile, "utf8") + "\\n");
`,
      );
   });

   afterAll(async () => {
      await new Promise<void>((resolve) => server.close(() => resolve()));
      fs.rmSync(dir, { recursive: true, force: true });
      restore();
   });

   it("is accepted by destination validation and refreshes and retries on 401", async () => {
      const { port } = server.address() as AddressInfo;
      const { accepted: destinations, rejected } = validateStorageDestinations([
         {
            name: NAME,
            type: "publisher",
            publisherConnection: {
               connectionUri: `http://127.0.0.1:${port}/api/v0/projects/${PROJECT}/connections/${NAME}`,
               tokenCommand: [
                  process.execPath,
                  path.join(dir, "token.js"),
                  tokenFile,
                  counter,
               ],
            },
         },
      ]);
      expect(rejected).toEqual([]);
      const [lake] = destinations;

      fs.writeFileSync(tokenFile, "lake-a");
      expect(await PUBLISHER.introspector.schemas(lake, {} as never)).toEqual([
         { name: "main", isHidden: false },
      ]);

      accepted.token = "lake-b";
      fs.writeFileSync(tokenFile, "lake-b");
      seen.length = 0;
      expect(await PUBLISHER.introspector.schemas(lake, {} as never)).toEqual([
         { name: "main", isHidden: false },
      ]);
      expect(Number(fs.readFileSync(counter, "utf8"))).toBe(2);
      expect(seen.map((line) => line.split(" ").pop())).toEqual([
         "lake-a",
         "lake-b",
      ]);
   });
});
