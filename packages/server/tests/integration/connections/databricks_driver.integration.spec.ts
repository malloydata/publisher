// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

import { afterEach, expect, it, setDefaultTimeout } from "bun:test";
import * as net from "net";
import path from "path";
import {
   singlePackageConfig,
   spawnServer,
   type SpawnedServer,
   writeSourcePackage,
} from "../../harness/spawn_server";

setDefaultTimeout(150_000);

let server: SpawnedServer | undefined;
const cleanups: (() => unknown)[] = [];
afterEach(async () => {
   await server?.stop();
   server = undefined;
   for (const cleanup of cleanups.splice(0)) await cleanup();
});

it("starts with a Databricks driver it cannot set up, and refuses only its connections", async () => {
   let reached = 0;
   const listener = net.createServer((socket) => {
      reached++;
      socket.destroy();
   });
   await new Promise<void>((done) =>
      listener.listen(0, "127.0.0.1", () => done()),
   );
   cleanups.push(() => listener.close());
   const { port } = listener.address() as net.AddressInfo;
   const pkg = writeSourcePackage("pkg");
   cleanups.push(pkg.cleanup);
   const databricks = {
      name: "dbx",
      type: "databricks",
      databricksConnection: {
         // The driver appends its own port, which the `?` keeps out of the way.
         host: `127.0.0.1:${port}?`,
         path: "/sql/1.0/warehouses/w",
         token: "made-up-token",
         defaultCatalog: "main",
      },
   };
   server = await spawnServer({
      preload: path.join(import.meta.dir, "databricks_driver_preload.ts"),
      config: singlePackageConfig("env", { name: "pkg", location: pkg.dir }, [
         databricks,
      ]),
   });
   await server.waitUntilServing();
   const post = async (route: string, body: unknown) => {
      const response = await fetch(`${server!.baseUrl}/api/v0${route}`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify(body),
      });
      return { status: response.status, text: await response.text() };
   };

   const local = await post(
      "/environments/env/packages/pkg/models/first.malloy/query",
      { query: "run: first_source -> { select: n }", compactJson: true },
   );
   expect(local.status).toBe(200);

   const query = await post("/environments/env/connections/dbx/sqlQuery", {
      sqlStatement: "SELECT 1",
   });
   expect(query.status).toBe(502);
   expect(query.text).toContain("Databricks connections are refused");
   expect(query.text).toContain("@databricks/sql");

   const tested = await post("/connections/test", databricks);
   expect(tested.text).toContain("Databricks connections are refused");
   expect(reached).toBe(0);
});
