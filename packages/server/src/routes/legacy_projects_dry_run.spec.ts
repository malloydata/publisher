// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A write with no dry run refuses `dryRun` with a 400, never ignoring it into
 * the real write its caller believes it is not making.
 */
import { describe, expect, it } from "bun:test";
import express from "express";
import request from "supertest";
import { API_PREFIX, buildRouteApp } from "../test_helpers/route_app";
import { registerLegacyRoutes } from "./server-old";

const LEGACY_API_PREFIX = "/api/v0";

function app(wrote: string[]) {
   const app = express();
   app.use(express.json());
   registerLegacyRoutes(app, {
      environmentStore: {
         addEnvironment: async () => {
            wrote.push("add");
            return {};
         },
         updateEnvironment: async () => {
            wrote.push("update");
            return {};
         },
         serializeEnvironment: () => ({ name: "x" }),
      },
      // Route registration reads these; these specs send them nothing.
      querySlots: {
         middleware: (_req: unknown, _res: unknown, next: () => void) => next(),
         tryAcquire: () => () => undefined,
         guard: <T>(handler: T) => handler,
      },
   } as unknown as Parameters<typeof registerLegacyRoutes>[1]);
   return app;
}

describe("the legacy /projects environment writes", () => {
   it.each(["true", "1", "yes"])(
      "refuse dryRun=%s with a 400 and write nothing",
      async (value) => {
         const wrote: string[] = [];
         const posted = await request(app(wrote))
            .post(`${LEGACY_API_PREFIX}/projects?dryRun=${value}`)
            .send({ name: "x" });
         const patched = await request(app(wrote))
            .patch(`${LEGACY_API_PREFIX}/projects/x?dryRun=${value}`)
            .send({});
         expect([posted.status, patched.status]).toEqual([400, 400]);
         expect(posted.body.message).toMatch(/dryRun/);
         expect(wrote).toEqual([]);
      },
   );

   it("still write with dryRun=false or none", async () => {
      const wrote: string[] = [];
      const posted = await request(app(wrote))
         .post(`${LEGACY_API_PREFIX}/projects?dryRun=false`)
         .send({ name: "x" });
      const patched = await request(app(wrote))
         .patch(`${LEGACY_API_PREFIX}/projects/x`)
         .send({});
      expect([posted.status, patched.status]).toEqual([200, 200]);
      expect(wrote).toEqual(["add", "update"]);
   });
});

describe("a write with no dry run", () => {
   it.each([
      ["delete", `${API_PREFIX}/environments/x`],
      ["post", `${API_PREFIX}/environments/x/connections/c`],
      ["patch", `${API_PREFIX}/environments/x/connections/c`],
      ["delete", `${API_PREFIX}/environments/x/connections/c`],
      ["patch", `${API_PREFIX}/environments/x/packages/p`],
      ["delete", `${API_PREFIX}/environments/x/packages/p`],
      ["patch", `${API_PREFIX}/environments/x/packages/p/versions/1.0.0`],
      ["delete", `${API_PREFIX}/environments/x/packages/p/versions/1.0.0`],
      ["put", `${API_PREFIX}/environments/x/packages/p/versions/1.0.0/inputs`],
      [
         "put",
         `${API_PREFIX}/environments/x/packages/p/versions/1.0.0/manifest`,
      ],
      ["put", `${API_PREFIX}/environments/x/packages/p/latest`],
      // A combined name is rewritten to its version's route.
      ["patch", `${API_PREFIX}/environments/x/packages/p___1.0.0`],
      ["delete", `${API_PREFIX}/environments/x/packages/p___1.0.0`],
      ["patch", `${LEGACY_API_PREFIX}/projects/x/packages/p___1.0.0`],
      ["delete", `${LEGACY_API_PREFIX}/projects/x/packages/p___1.0.0`],
      ["delete", `${LEGACY_API_PREFIX}/projects/x`],
      ["post", `${LEGACY_API_PREFIX}/projects/x/packages`],
      ["patch", `${LEGACY_API_PREFIX}/projects/x/packages/p`],
      ["delete", `${LEGACY_API_PREFIX}/projects/x/packages/p`],
   ] as const)(
      "refuses dryRun on %s %s and never reaches the write",
      async (method, path) => {
         const wrote: string[] = [];
         const write = (name: string) => async () => {
            wrote.push(name);
            return {};
         };
         const app = buildRouteApp({
            environmentStore: {
               deleteEnvironment: write("delete environment"),
            },
            connectionController: {
               addConnection: write("add connection"),
               updateConnection: write("update connection"),
               deleteConnection: write("delete connection"),
            },
            packageController: {
               addPackage: write("add"),
               updatePackage: write("update"),
               deletePackage: write("delete"),
            },
            versionController: {
               updateVersion: write("update version"),
               deleteVersion: write("delete version"),
               putInputs: write("put inputs"),
               setManifest: write("set manifest"),
               setLatest: write("set latest"),
            },
         } as never);
         const send = (query: string) =>
            request(app)[method](`${path}${query}`).send({ name: "p" });
         const refused = await send("?dryRun=true");
         expect(refused.status).toBe(400);
         expect(refused.body.message).toContain("dryRun is not supported");
         expect(wrote).toEqual([]);
         await send("?dryRun=false");
         expect(wrote).toHaveLength(1);
      },
   );
});
