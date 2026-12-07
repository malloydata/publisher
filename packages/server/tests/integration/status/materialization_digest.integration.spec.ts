// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

/**
 * The materialization summary over the real stack: the digest on each
 * package's `GET /api/v0/status` entry (inline fields on and off), the rows
 * on a reload's response, and the rows a package-scope compile answers. The
 * rows themselves are unit-tested beside `materialization_summary.ts`.
 */

import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import {
   spawnServer,
   type SpawnedServer,
   writeSourcePackage,
} from "../../harness/spawn_server";

setDefaultTimeout(150_000);

const ENV = "digest-env";
const MODEL = `##! experimental.persistence
#(materialize) name="orders_t"
source: orders is duckdb.sql("select 1 as id, 'east' as region") -> { select: * }
`;

interface StatusPackage {
   name?: string;
   materializationDigest?: {
      mode: string;
      counts: Record<string, number>;
      notServed: { name: string; state: string; serves: string }[];
   };
}

async function statusEntry(
   server: SpawnedServer,
   name: string,
): Promise<StatusPackage | undefined> {
   const res = await fetch(`${server.baseUrl}/api/v0/status`);
   const body = (await res.json()) as {
      environments: { name: string; packages?: StatusPackage[] }[];
   };
   return body.environments
      .find((e) => e.name === ENV)
      ?.packages?.find((p) => p.name === name);
}

for (const inline of ["on", "off"]) {
   describe(`the materialization digest on /status (inline fields ${inline})`, () => {
      let server: SpawnedServer;
      const cleanups: (() => void)[] = [];

      beforeAll(async () => {
         const persisted = writeSourcePackage("persisted", {
            "orders.malloy": MODEL,
         });
         const plain = writeSourcePackage("plain");
         cleanups.push(persisted.cleanup, plain.cleanup);
         server = await spawnServer({
            env: { PUBLISHER_PACKAGE_INLINE_FIELDS: inline },
            config: {
               frozenConfig: false,
               environments: [
                  {
                     name: ENV,
                     packages: [
                        { name: "persisted", location: persisted.dir },
                        { name: "plain", location: plain.dir },
                     ],
                     connections: [],
                  },
               ],
            },
         });
         await server.waitUntilServing();
      });

      afterAll(async () => {
         await server?.stop();
         for (const cleanup of cleanups) cleanup();
      });

      it("counts a materializing package's items by state, and lists what is not served", async () => {
         const entry = await statusEntry(server, "persisted");
         expect(entry?.materializationDigest).toMatchObject({
            counts: {
               built: 0,
               awaiting_build: 1,
               not_buildable: 0,
               refused: 0,
               failed: 0,
            },
            hiddenNotServed: 0,
            notServed: [
               {
                  name: "orders",
                  state: "awaiting_build",
                  serves: "after_build",
               },
            ],
         });
      });

      it("leaves the digest off a package that materializes nothing", async () => {
         const entry = await statusEntry(server, "plain");
         expect(entry).toBeDefined();
         expect(entry?.materializationDigest).toBeUndefined();
      });
   });
}

describe("the materialization summary on reload and compile", () => {
   let server: SpawnedServer;
   let cleanup: () => void;

   beforeAll(async () => {
      const persisted = writeSourcePackage("persisted", {
         "orders.malloy": MODEL,
      });
      cleanup = persisted.cleanup;
      server = await spawnServer({
         config: {
            frozenConfig: false,
            environments: [
               {
                  name: ENV,
                  packages: [{ name: "persisted", location: persisted.dir }],
                  connections: [],
               },
            ],
         },
      });
      await server.waitUntilServing();
   });

   afterAll(async () => {
      await server?.stop();
      cleanup?.();
   });

   it("a reload answers each item with its verdict", async () => {
      const res = await fetch(
         `${server.baseUrl}/api/v0/environments/${ENV}/packages/persisted?reload=true`,
      );
      expect(res.status).toBe(200);
      const body = (await res.json()) as {
         materializationSummary?: { items: Record<string, unknown>[] };
      };
      expect(body.materializationSummary?.items).toEqual([
         expect.objectContaining({
            name: "orders",
            kind: "materialize",
            state: "awaiting_build",
            serves: "after_build",
         }),
      ]);
   });

   it("a package-scope compile answers each item, judging no serving", async () => {
      const res = await fetch(
         `${server.baseUrl}/api/v0/environments/${ENV}/packages/persisted/models/orders.malloy/compile`,
         {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ scope: "package" }),
         },
      );
      expect(res.status).toBe(200);
      const body = (await res.json()) as {
         materializationSummary?: { items: Record<string, unknown>[] };
      };
      expect(body.materializationSummary?.items).toEqual([
         expect.objectContaining({
            name: "orders",
            sourceID: "orders@orders.malloy",
            serves: "not_judged",
         }),
      ]);
   });
});
