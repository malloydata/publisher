// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The legacy `/projects` alias has no dry run: `dryRun` is refused with a 400,
 * never ignored into the real write its caller believes it is not making.
 */
import { describe, expect, it } from "bun:test";
import express from "express";
import request from "supertest";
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
