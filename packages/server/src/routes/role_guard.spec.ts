// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `role: build` main API answers exactly the routes in BUILD_ROUTES and
 * refuses every other one the app registers, so a route added later is
 * refused until it is listed.
 */

import { describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import request from "supertest";
import { logger } from "../logger";
import {
   API_PREFIX,
   buildRouteApp,
   registeredRoutes,
} from "../test_helpers/route_app";
import { BUILD_ROUTES, buildAnswers } from "./role_guard";

const ENV = `${API_PREFIX}/environments/x`;
const PKG = `${ENV}/packages/x`;

const metricsHandler: import("express").RequestHandler = (_req, res) => {
   res.send("metrics");
};

/** Controllers that answer what each build route asks of them. */
const STUBS = {
   environmentStore: {
      getStatus: async () => ({}),
      getEnvironment: async () => ({ serialize: () => ({ name: "e" }) }),
      addEnvironment: async () => ({ serialize: () => ({ name: "e" }) }),
      updateEnvironment: async () => ({ serialize: () => ({ name: "e" }) }),
      serializeEnvironment: async () => ({ name: "e" }),
   },
   themeStore: { isReady: () => false },
   watchModeController: {
      current: () => ({
         enabled: false,
         environmentName: "",
         watchingPath: "",
      }),
   },
   connectionController: {
      listConnections: async () => [{ name: "c" }],
      getConnection: async () => ({ name: "c" }),
   },
   packageController: {
      addPackage: async () => undefined,
      getPackage: async () => ({ name: "p" }),
      getPackageBuildPlan: async () => ({ sources: {} }),
   },
   versionController: { setManifest: async () => ({ bound: true }) },
   materializationController: {
      stopMaterialization: async () => ({ id: "m" }),
      createMaterialization: async () => ({ id: "m" }),
      listMaterializations: async () => [{ id: "m" }],
      getMaterialization: async () => ({ id: "m" }),
   },
} as never;

/** A registered route's path with `x` in each parameter and wildcard. */
const concrete = (route: string): string =>
   route.replace(/:\w+\??/g, "x").replace(/\*\??/g, "x");

const buildHost = () => buildRouteApp(STUBS, { role: "build", metricsHandler });

/** One request per BUILD_ROUTES entry, and the status each answers in a build process. */
const ALLOWED: Array<{
   method: "GET" | "POST" | "PATCH" | "PUT";
   path: string;
   query?: string;
   statuses: number[];
}> = [
   { method: "GET", path: "/health", statuses: [200] },
   { method: "GET", path: "/health/liveness", statuses: [200] },
   // 503 until the process reports ready, which a unit test never does.
   { method: "GET", path: "/health/readiness", statuses: [200, 503] },
   { method: "GET", path: "/metrics", statuses: [200] },
   { method: "GET", path: `${API_PREFIX}/status`, statuses: [200] },
   { method: "POST", path: `${API_PREFIX}/environments`, statuses: [200] },
   { method: "PATCH", path: ENV, statuses: [200] },
   { method: "POST", path: `${ENV}/packages`, statuses: [200] },
   { method: "GET", path: `${PKG}/build-plan`, statuses: [200] },
   { method: "PUT", path: `${PKG}/versions/x/manifest`, statuses: [200] },
   { method: "POST", path: `${PKG}/materializations`, statuses: [201] },
   { method: "GET", path: `${PKG}/materializations/x`, statuses: [200] },
   {
      method: "POST",
      path: `${PKG}/materializations/x`,
      query: "?action=cancel",
      statuses: [200],
   },
];

describe("build role guard", () => {
   it("answers every route it lists", async () => {
      // Each BUILD_ROUTES entry has one row here, and no row is without one.
      expect(
         ALLOWED.map(({ method, path }) => `${method} ${path}`).sort(),
      ).toEqual(
         BUILD_ROUTES.map(
            ({ method, path }) => `${method} ${concrete(path)}`,
         ).sort(),
      );
      const app = buildHost();
      for (const { method, path, query = "", statuses } of ALLOWED) {
         const res = await request(app)[method.toLowerCase() as "get"](
            `${path}${query}`,
         );
         expect(statuses, `${method} ${path} answered ${res.status}`).toContain(
            res.status,
         );
         expect(res.body?.reason, `${method} ${path}`).not.toBe(
            "ROLE_NOT_SERVING",
         );
      }
   });

   it("lists only routes the app registers", () => {
      const registered = new Set(
         registeredRoutes(buildHost()).map(
            ({ method, path }) => `${method} ${path}`,
         ),
      );
      for (const { method, path } of BUILD_ROUTES) {
         expect(registered.has(`${method} ${path}`), `${method} ${path}`).toBe(
            true,
         );
      }
   });

   it("refuses every other route the app registers, 403 ROLE_NOT_SERVING (fails closed)", async () => {
      const listed = new Set(
         BUILD_ROUTES.map(({ method, path }) => `${method} ${path}`),
      );
      const app = buildHost();
      const quiet = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         const refused = registeredRoutes(app).filter(
            ({ method, path }) => !listed.has(`${method} ${path}`),
         );
         // Query, MCP-adjacent and Console-adjacent routes are among them.
         expect(refused.length).toBeGreaterThan(50);
         for (const { method, path } of refused) {
            const verb = method.toLowerCase();
            if (!["get", "post", "put", "patch", "delete"].includes(verb)) {
               continue;
            }
            const res = await request(app)[verb as "get"](concrete(path));
            expect(res.status, `${method} ${path}`).toBe(403);
            expect(res.body, `${method} ${path}`).toEqual({
               code: 403,
               message: expect.stringContaining("role"),
               reason: "ROLE_NOT_SERVING",
               retry: "other_replica",
               scope: "copy",
            });
         }
      } finally {
         quiet.mockRestore();
      }
   });

   it("binds a manifest in a build process, from the canonical PUT and from the legacy combined-name PATCH, and refuses a plain package PATCH", async () => {
      const calls: unknown[][] = [];
      const app = buildRouteApp(
         {
            versionController: {
               setManifest: async (...args: unknown[]) => {
                  calls.push(args);
                  return { bound: true };
               },
            },
            packageController: {
               updatePackage: async () => {
                  throw new Error("the general package update must not run");
               },
            },
         } as never,
         { role: "build" },
      );
      const quiet = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         const body = { manifestLocation: "s3://b/m.json" };
         const put = await request(app)
            .put(`${PKG}/versions/1.0.0/manifest`)
            .send(body);
         const legacy = await request(app)
            .patch(`${ENV}/packages/p___1.0.0`)
            .send(body);
         expect([put.status, legacy.status]).toEqual([200, 200]);
         // The control plane's call carries `manifestLocation` and nothing else.
         expect(calls[0][3]).toEqual(body);
         expect(
            calls.map(([e, p, v, , options]) => [
               e,
               p,
               v,
               (options as { legacyPatch: boolean }).legacyPatch,
            ]),
         ).toEqual([
            ["x", "x", "1.0.0", false],
            ["x", "p", "1.0.0", true],
         ]);
         const plain = await request(app).patch(`${ENV}/packages/p`).send(body);
         expect(plain.status).toBe(403);
         expect(plain.body.reason).toBe("ROLE_NOT_SERVING");
         expect(
            (await request(app).delete(`${ENV}/packages/p___1.0.0`)).status,
         ).toBe(403);
      } finally {
         quiet.mockRestore();
      }
   });

   it("answers the environment PATCH and POST a host drives with ?dryRun=true, through the dry run and never the write", async () => {
      const dry: unknown[][] = [];
      const wrote: string[] = [];
      const app = buildRouteApp(
         {
            environmentStore: {
               dryRunUpdateEnvironment: async (...args: unknown[]) => {
                  dry.push(["PATCH", ...args]);
                  return { name: "x", syncs: [] };
               },
               dryRunAddEnvironment: async (...args: unknown[]) => {
                  dry.push(["POST", ...args]);
                  return { name: "x", syncs: [] };
               },
               updateEnvironment: async () => {
                  wrote.push("update");
               },
               addEnvironment: async () => {
                  wrote.push("add");
               },
            },
         } as never,
         { role: "build" },
      );
      const body = { name: "x", syncs: [] };
      const patched = await request(app).patch(`${ENV}?dryRun=true`).send(body);
      const posted = await request(app)
         .post(`${API_PREFIX}/environments?dryRun=true`)
         .send(body);
      expect([patched.status, posted.status]).toEqual([200, 200]);
      expect(dry).toEqual([
         ["PATCH", "x", body],
         ["POST", body],
      ]);
      expect(wrote).toEqual([]);
      const bad = await request(app).patch(`${ENV}?dryRun=1`).send(body);
      const badPost = await request(app)
         .post(`${API_PREFIX}/environments?dryRun=1`)
         .send(body);
      expect([bad.status, badPost.status]).toEqual([400, 400]);
      expect(wrote).toEqual([]);
   });

   it("refuses a legacy /projects route, the stop of a materialization included", async () => {
      const quiet = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         const app = buildHost();
         for (const [method, url] of [
            [
               "post",
               `${API_PREFIX}/projects/x/packages/x/materializations/x?action=stop`,
            ],
            ["get", `${API_PREFIX}/projects/x/packages/x/materializations`],
            ["get", `${API_PREFIX}/projects/x`],
            // Rewritten to listed routes (the manifest PUT, the package read), still refused.
            ["patch", `${API_PREFIX}/projects/x/packages/p___1.0.0`],
            ["get", `${API_PREFIX}/projects/x/packages/p___1.0.0`],
         ] as const) {
            const res = await request(app)[method](url);
            expect(res.status, url).toBe(403);
            expect(res.body.reason, url).toBe("ROLE_NOT_SERVING");
         }
      } finally {
         quiet.mockRestore();
      }
   });

   it("refuses the reads a host does not make, the package status among them", async () => {
      const quiet = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         const app = buildHost();
         for (const url of [
            `${PKG}/status`,
            PKG,
            ENV,
            `${ENV}/connections`,
            `${ENV}/connections/x`,
            `${PKG}/materializations`,
         ]) {
            const res = await request(app).get(url);
            expect(res.status, url).toBe(403);
            expect(res.body.reason, url).toBe("ROLE_NOT_SERVING");
         }
      } finally {
         quiet.mockRestore();
      }
   });

   it("refuses the version inputs and checks routes, which sync-infra does not list, with no controller reached", async () => {
      const quiet = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         // An unstubbed version controller throws if a route runs.
         const app = buildRouteApp({}, { role: "build" });
         for (const [method, url] of [
            ["get", `${PKG}/versions/1.0.0/inputs`],
            ["put", `${PKG}/versions/1.0.0/inputs`],
            ["post", `${PKG}/versions/1.0.0/checks`],
         ] as const) {
            const res = await request(app)[method](url).send({});
            expect(res.status, `${method} ${url}`).toBe(403);
            expect(res.body.reason, `${method} ${url}`).toBe(
               "ROLE_NOT_SERVING",
            );
         }
      } finally {
         quiet.mockRestore();
      }
   });

   it("refuses a query, with no controller reached", async () => {
      const quiet = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         // An unstubbed query controller throws if the route runs.
         const res = await request(buildRouteApp({}, { role: "build" }))
            .post(`${PKG}/models/m.malloy/query`)
            .send({ query: "run: s -> v" });
         expect(res.status).toBe(403);
         expect(res.body.reason).toBe("ROLE_NOT_SERVING");
      } finally {
         quiet.mockRestore();
      }
   });

   it("mounts no Console: its root and its fallback are refused, not served", async () => {
      const root = fs.mkdtempSync(path.join(os.tmpdir(), "console-"));
      fs.writeFileSync(
         path.join(root, "index.html"),
         "<html>CONSOLE-PAGE-MARKER</html>",
      );
      const quiet = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         const served = buildRouteApp({}, { consoleRoot: root });
         expect((await request(served).get("/")).status).toBe(200);
         const app = buildRouteApp({}, { consoleRoot: root, role: "build" });
         for (const url of ["/", "/index.html", "/some/console/page"]) {
            const res = await request(app).get(url);
            expect(res.status, url).toBe(403);
            expect(res.text, url).not.toContain("CONSOLE-PAGE-MARKER");
         }
      } finally {
         quiet.mockRestore();
         fs.rmSync(root, { recursive: true, force: true });
      }
   });

   it("puts the frame-ancestors policy on a refusal, and sits ahead of the probes", async () => {
      const quiet = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         const res = await request(buildHost()).get(`${API_PREFIX}/theme`);
         expect(res.status).toBe(403);
         expect(res.headers["content-security-policy"]).toContain(
            "frame-ancestors",
         );
      } finally {
         quiet.mockRestore();
      }
   });
});

describe("buildAnswers on a hostile path", () => {
   it("judges a long run of slashes in linear time, before anything else reads the request", () => {
      // A run of slashes before one more character is what a trailing-slash regex backtracks over.
      for (const path of [
         `${"/".repeat(256 * 1024)}x`,
         `${API_PREFIX}${"/".repeat(256 * 1024)}x`,
         "/".repeat(256 * 1024),
      ]) {
         const started = performance.now();
         expect(buildAnswers("GET", path)).toBe(false);
         expect(performance.now() - started).toBeLessThan(250);
      }
   });
});

describe("buildAnswers", () => {
   it("matches a listed route by method and segments, whatever a parameter holds", () => {
      expect(buildAnswers("GET", `${PKG}/materializations/any-id`)).toBe(true);
      // A trailing slash, and HEAD, reach the same handler in Express.
      expect(buildAnswers("GET", `${PKG}/materializations/x/`)).toBe(true);
      expect(buildAnswers("HEAD", `${PKG}/materializations/x`)).toBe(true);
   });

   it("refuses another method on a listed path, and a path that only starts like one", () => {
      expect(buildAnswers("DELETE", ENV)).toBe(false);
      expect(buildAnswers("PUT", ENV)).toBe(false);
      expect(buildAnswers("POST", `${PKG}`)).toBe(false);
      expect(buildAnswers("DELETE", `${PKG}/materializations/x`)).toBe(false);
      expect(buildAnswers("PUT", `${PKG}/materializations/x`)).toBe(false);
      expect(buildAnswers("GET", `${API_PREFIX}/environments`)).toBe(false);
      expect(buildAnswers("GET", `${ENV}/packages`)).toBe(false);
      expect(buildAnswers("GET", `${PKG}/models`)).toBe(false);
      expect(buildAnswers("GET", `${PKG}/materializations/x/extra`)).toBe(
         false,
      );
      expect(buildAnswers("GET", "/health/other")).toBe(false);
      expect(buildAnswers("GET", "/")).toBe(false);
   });

   it("refuses an empty parameter segment and a different case", () => {
      expect(
         buildAnswers("GET", `${API_PREFIX}/environments//packages/p`),
      ).toBe(false);
      expect(buildAnswers("GET", `${API_PREFIX.toUpperCase()}/status`)).toBe(
         false,
      );
   });
});
