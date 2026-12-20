// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Status/body contracts of core routes over the real route table and error
 * mapping, with the real controller wherever its own logic is under test and
 * a stub only where it would reach storage or a database.
 */

import { afterAll, afterEach, beforeAll, describe, expect, it } from "bun:test";
import { EventEmitter } from "events";
import * as http from "http";
import type { AddressInfo } from "net";
import request from "supertest";
import { ConnectionController } from "../controller/connection.controller";
import { ReportController } from "../controller/report.controller";
import { setMaxSseConnectionsForTests } from "./api";
import {
   startClosingListener,
   type ClosingListener,
} from "../test_helpers/closing_listener";
import { API_PREFIX, buildRouteApp } from "../test_helpers/route_app";
import { installSettings } from "../test_helpers/settings_env";
import { fakeOf } from "../test_helpers/store_fakes";
import type { ConnectionAdmin } from "../service/server_root/environment_ports";

describe("PUT …/models/{path} (report write)", () => {
   it("answers 403 under frozenConfig", async () => {
      const reportController = new ReportController({
         publisherConfigIsFrozen: true,
         getEnvironment: () => Promise.reject(new Error("not looked up")),
      });
      const res = await request(buildRouteApp({ reportController }))
         .put(`${API_PREFIX}/environments/env/packages/pkg/models/r.malloy`)
         .send({ source: '## artifact { layout="grid" }\n' });
      expect(res.status).toBe(403);
      expect(res.body.message).toContain("frozenConfig");
   });
});

describe("POST /connections/test", () => {
   const SECRET = "hunter2-route-secret";
   let unreachable: ClosingListener;
   let restoreSettings: () => void;
   beforeAll(async () => {
      unreachable = await startClosingListener();
      // A DuckDB connection needs setupSQL or an attachment to be valid at all.
      restoreSettings = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
   });
   afterAll(async () => {
      await unreachable.close();
      restoreSettings();
   });

   const test = (body: unknown) =>
      request(
         buildRouteApp({
            connectionController: new ConnectionController(
               fakeOf<ConnectionAdmin>({}),
            ),
         }),
      )
         .post(`${API_PREFIX}/connections/test`)
         .send(body as object);

   const DUCKDB = {
      name: "probe",
      type: "duckdb",
      duckdbConnection: { setupSQL: "SELECT 1" },
   };

   it.each([
      ["bare", DUCKDB],
      ["wrapped in { config }", { config: DUCKDB }],
   ])("answers a valid DuckDB config (%s) with ok", async (_, body) => {
      const res = await test(body);
      expect(res.status).toBe(200);
      expect(res.body.status).toBe("ok");
   });

   it.each([
      ["an empty body", {}],
      ["a missing type", { name: "probe" }],
      ["an unsafe duckdb name", { name: "../evil", type: "duckdb" }],
   ])("answers %s with 400", async (_, body) => {
      expect((await test(body)).status).toBe(400);
   });

   it("answers a connection that fails as failed, without echoing its secret", async () => {
      const res = await test({
         name: "probe_pg",
         type: "postgres",
         postgresConnection: {
            host: "127.0.0.1",
            port: unreachable.port,
            userName: "alice",
            password: SECRET,
            databaseName: "db",
         },
      });
      expect(res.status).toBe(200);
      expect(res.body.status).toBe("failed");
      expect(res.body.errorMessage).toBeTruthy();
      expect(res.text).not.toContain(SECRET);
   }, 30_000);
});

describe("GET /status", () => {
   const STATUS = {
      operationalState: "serving",
      version: "9.9.9",
      environments: [{ name: "env" }],
   };
   const app = (storageReady: boolean, calls: unknown[] = []) =>
      buildRouteApp({
         environmentStore: {
            getStatus: async (options: unknown) => {
               calls.push(options);
               return STATUS as never;
            },
         },
         themeStore: {
            get: async () => ({ defaultMode: "dark" }),
            isReady: () => storageReady,
         },
         watchModeController: {
            current: () => ({
               enabled: false,
               environmentName: "",
               watchingPath: "",
            }),
         },
      });

   it.each([
      ["before storage is ready, an empty theme", false, {}],
      ["once storage is ready, the saved theme", true, { defaultMode: "dark" }],
   ])("carries %s", async (_, ready, theme) => {
      const res = await request(app(ready)).get(`${API_PREFIX}/status`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({ ...STATUS, theme });
   });

   it("lists loading packages only for includeLoading=true", async () => {
      const calls: unknown[] = [];
      for (const q of ["", "?includeLoading=true", "?includeLoading=false"]) {
         await request(app(false, calls)).get(`${API_PREFIX}/status${q}`);
      }
      expect(calls).toEqual([
         { includeLoading: false },
         { includeLoading: true },
         { includeLoading: false },
      ]);
   });

   it("refuses an includeLoading that is not true or false, quoting it", async () => {
      const calls: unknown[] = [];
      for (const q of ["1", "TRUE", "yes"]) {
         const res = await request(app(false, calls)).get(
            `${API_PREFIX}/status?includeLoading=${q}`,
         );
         expect(res.status).toBe(400);
         expect(res.body.message).toContain(`"${q}"`);
      }
      expect(calls).toEqual([]);
   });
});

describe("POST /environments with a connection that lists a destination's schema", () => {
   const catalog = {
      host: "catalog.internal",
      databaseName: "ducklake",
      userName: "publisher",
      password: "catalog-secret",
   };
   const lake = (name: string, ducklake: object, extra: object = {}) => ({
      name,
      type: "ducklake",
      ...extra,
      ducklakeConnection: {
         catalog: { postgresConnection: catalog },
         storage: { bucketUrl: `gs://managed-tier/${name}` },
         ...ducklake,
      },
   });

   it("is refused 400 before the environment store is touched", async () => {
      let added = 0;
      const res = await request(
         buildRouteApp({
            environmentStore: {
               addEnvironment: () => {
                  added++;
                  return Promise.reject(new Error("reached the store"));
               },
            } as never,
         }),
      )
         .post(`${API_PREFIX}/environments`)
         .send({
            name: "overlap",
            connections: [
               lake(
                  "models",
                  { readableSchemas: ["materialized"] },
                  { managed: true },
               ),
            ],
            storageDestinations: [
               lake("lake", { destinationSchema: "materialized" }),
            ],
         });
      expect(res.status).toBe(400);
      expect(res.body.message).toContain("readableSchemas");
      expect(added).toBe(0);
   });
});

describe("the plain 503s", () => {
   it("GET /theme before theme storage is ready answers UNAVAILABLE, with no Retry-After", async () => {
      const res = await request(
         buildRouteApp({ themeStore: { isReady: () => false } }),
      ).get(`${API_PREFIX}/theme`);
      expect(res.status).toBe(503);
      expect(res.body.reason).toBe("UNAVAILABLE");
      expect(res.headers["retry-after"]).toBeUndefined();
   });

   describe("a live-reload stream past the cap", () => {
      let server: http.Server | undefined;
      const sockets: http.ClientRequest[] = [];
      afterAll(() => setMaxSseConnectionsForTests(undefined));
      afterEach(async () => {
         for (const s of sockets.splice(0)) s.destroy();
         server?.closeAllConnections();
         await new Promise((resolve) => server?.close(resolve));
         server = undefined;
      });

      it("answers ADMISSION_REFUSED with Retry-After: the server has no room for it now", async () => {
         setMaxSseConnectionsForTests(1);
         const app = buildRouteApp({
            environmentStore: {
               getEnvironment: async () =>
                  ({ getPackage: async () => ({}) }) as never,
            },
            watchModeController: {
               isWatching: () => false,
               changeCount: () => 0,
               events: new EventEmitter(),
            } as never,
         });
         server = await new Promise<http.Server>((resolve) => {
            const s = app.listen(0, "127.0.0.1", () => resolve(s));
         });
         const { port } = server.address() as AddressInfo;
         const path = `${API_PREFIX}/environments/env/packages/pkg/events`;
         // The first stream holds the one slot open.
         await new Promise<void>((resolve, reject) => {
            const held = http.get({ host: "127.0.0.1", port, path }, (res) => {
               expect(res.statusCode).toBe(200);
               res.once("data", () => resolve());
            });
            held.on("error", reject);
            sockets.push(held);
         });
         const res = await request(`http://127.0.0.1:${port}`).get(path);
         expect(res.status).toBe(503);
         expect(res.body.reason).toBe("ADMISSION_REFUSED");
         expect(res.headers["retry-after"]).toBeDefined();
      });
   });
});
