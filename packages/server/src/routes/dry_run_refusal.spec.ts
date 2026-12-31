// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A write with no dry run refuses `dryRun` with a 400, never ignoring it into
 * the real write its caller believes it is not making.
 */
import { describe, expect, it } from "bun:test";
import express from "express";
import request from "supertest";
import type { WatchModeController } from "../controller/watch-mode.controller";
import {
   API_PREFIX,
   buildRouteApp,
   registeredRoutes,
} from "../test_helpers/route_app";
import { createAdminApp } from "./admin";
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

/** The routes that take `dryRun`; every other write refuses it. */
const TAKES_DRY_RUN = [
   `POST ${API_PREFIX}/environments`,
   `PATCH ${API_PREFIX}/environments/:environmentName`,
   `POST ${API_PREFIX}/environments/:environmentName/packages`,
];

/** Every route of `app` that is not a read, with a path a request can name it by. */
const writesOf = (app: express.Express) =>
   registeredRoutes(app)
      .filter(({ method }) => method !== "GET" && method !== "HEAD")
      .map(({ method, path }) => ({
         route: `${method} ${path}`,
         method,
         path: path
            .replace(/:(\w+)/g, (_, name: string) =>
               /^version/i.test(name) ? "1.0.0" : "x",
            )
            .replace(/\*\??/g, "m.malloy"),
      }));

const send = (app: express.Express, method: string, url: string) =>
   request(app)[method.toLowerCase() as "post"](url).send({ name: "p" });

// Only the access record is stubbed, so a request that reaches a handler's work answers 500, never this 400.
describe("every write refuses dryRun=true before its handler runs", () => {
   const recorded: unknown[] = [];
   const main = buildRouteApp({
      queryController: {
         recordRefusal: async (...args: unknown[]) => {
            recorded.push(args.at(-1));
         },
      },
   } as never);
   const admin = createAdminApp(null, {} as WatchModeController);

   it("walks both apps' writes, the three that take dryRun among them", () => {
      expect(writesOf(main).map(({ route }) => route)).toEqual(
         expect.arrayContaining(TAKES_DRY_RUN),
      );
      expect(writesOf(admin).length).toBeGreaterThan(0);
   });

   it.each(
      [main, admin].flatMap((app) =>
         writesOf(app)
            .filter(({ route }) => !TAKES_DRY_RUN.includes(route))
            .map((write) => [write.route, app, write] as const),
      ),
   )("%s", async (_route, app, { method, path }) => {
      const refused = await send(app, method, `${path}?dryRun=true`);
      expect(refused.body.message).toStartWith(
         `dryRun is not supported on ${method} ${path}: `,
      );
      expect(refused.status).toBe(400);
   });

   it.each(["environments", "projects"])(
      "writes a refused /%s model query's access record",
      async (scope) => {
         recorded.length = 0;
         await send(
            main,
            "POST",
            `${API_PREFIX}/${scope}/x/packages/p/models/m.malloy/query?dryRun=true`,
         );
         expect(recorded).toEqual([
            expect.objectContaining({
               message: expect.stringContaining("dryRun is not supported"),
            }),
         ]);
      },
   );

   it("names the routes that take it", async () => {
      const { body } = await send(
         main,
         "DELETE",
         `${API_PREFIX}/environments/x?dryRun=true`,
      );
      expect(body.message).toEndWith(
         `only POST ${API_PREFIX}/environments, ` +
            `PATCH ${API_PREFIX}/environments/{environmentName} and ` +
            `POST ${API_PREFIX}/environments/{environmentName}/packages take it.`,
      );
   });
});

describe("a write named by a combined package name", () => {
   it.each([
      ["PATCH", `${API_PREFIX}/environments/x/packages/p___1.0.0`],
      ["DELETE", `${API_PREFIX}/environments/x/packages/p___1.0.0`],
      ["PATCH", `${LEGACY_API_PREFIX}/projects/x/packages/p___1.0.0`],
      ["DELETE", `${LEGACY_API_PREFIX}/projects/x/packages/p___1.0.0`],
   ])(
      "refuses dryRun on %s %s, naming what the caller sent",
      async (method, path) => {
         const wrote: string[] = [];
         const app = buildRouteApp({
            versionController: {
               setManifest: async () => wrote.push("set manifest"),
               deleteVersion: async () => wrote.push("delete version"),
            },
         } as never);
         const refused = await send(app, method, `${path}?dryRun=true`);
         expect(refused.status).toBe(400);
         expect(refused.body.message).toStartWith(
            `dryRun is not supported on ${method} ${path}: `,
         );
         expect(wrote).toEqual([]);
         await send(app, method, `${path}?dryRun=false`);
         expect(wrote).toHaveLength(1);
      },
   );
});

it("a manifest bind's refusal keeps the reason a host reads to not resend", async () => {
   const refused = await send(
      buildRouteApp(),
      "PUT",
      `${API_PREFIX}/environments/x/packages/p/versions/1.0.0/manifest?dryRun=true`,
   );
   expect([refused.status, refused.body.reason]).toEqual([
      400,
      "INVALID_REQUEST",
   ]);
});
