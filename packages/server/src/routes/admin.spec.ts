// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { type AddressInfo, connect } from "node:net";
import request from "supertest";
import type { WatchModeController } from "../controller/watch-mode.controller";
import { EnvironmentNotFoundError } from "../errors";
import { markNotReady, markReady } from "../service/server_root/health";
import {
   CatalogAdmin,
   CatalogAdminError,
   catalogAdminConfig,
   connectionStringAsRole,
} from "../service/admin/catalog_admin";
import { logger } from "../logger";
import { settings } from "../settings";
import { buildRouteApp } from "../test_helpers/route_app";
import { withSettings } from "../test_helpers/settings_env";
import { createAdminApp, resolveAdminAllowedHosts } from "./admin";

/** The admin port the variables `env` give a server. */
const adminPort = (env: Record<string, string>) =>
   withSettings({ env }, () => settings.get("admin.port"));

/** The admin host the variables `env` give a server. */
const adminHost = (env: Record<string, string>) =>
   withSettings({ env }, () => settings.get("admin.host"));

/** The catalog configuration the variables `env` give a server. */
const catalogConfigFrom = (env: Record<string, string>) =>
   withSettings({ env }, () => catalogAdminConfig());

const catalogs = (over: Partial<CatalogAdmin>): CatalogAdmin =>
   over as unknown as CatalogAdmin;

const watched = { environmentName: "" };
const watch = {
   current: () => ({
      enabled: !!watched.environmentName,
      environmentName: watched.environmentName,
      watchingPath: watched.environmentName
         ? `/srv/${watched.environmentName}`
         : "",
   }),
   watch: async (name: string) => {
      if (name === "missing") {
         throw new EnvironmentNotFoundError(`Environment ${name} not found`);
      }
      watched.environmentName = name;
      return watch.current();
   },
   unwatch: async () => {
      watched.environmentName = "";
   },
} as unknown as WatchModeController & {
   current: () => { enabled: boolean };
};

describe("the admin listener", () => {
   it("is off unless a port is given, and refuses one that is not a port", () => {
      expect(adminPort({})).toBeUndefined();
      expect(adminPort({ PUBLISHER_ADMIN_PORT: " " })).toBeUndefined();
      expect(adminPort({ PUBLISHER_ADMIN_PORT: "4050" })).toBe(4050);
      expect(() => adminPort({ PUBLISHER_ADMIN_PORT: "fifty" })).toThrow(
         'admin.port from PUBLISHER_ADMIN_PORT: expected an integer from 0 to 65535, got "fifty"',
      );
   });

   it("binds loopback unless told otherwise, and does not follow the main API's host", () => {
      expect(adminHost({})).toBe("127.0.0.1");
      expect(adminHost({ PUBLISHER_HOST: "0.0.0.0" })).toBe("127.0.0.1");
      expect(adminHost({ PUBLISHER_ADMIN_HOST: "0.0.0.0" })).toBe("0.0.0.0");
   });

   it("serves /metrics only when handed the handler, as an admin-only process is", async () => {
      expect(
         (await request(createAdminApp(null, watch)).get("/metrics")).status,
      ).toBe(404);
      const app = createAdminApp(null, null, {
         metrics: (_req, res) => {
            res.type("text/plain").send("publisher_up 1\n");
         },
      });
      const res = await request(app).get("/metrics");
      expect([res.status, res.text]).toEqual([200, "publisher_up 1\n"]);
   });

   it("answers 503 on every catalog route when no catalog database is configured", async () => {
      const res = await request(createAdminApp(null, watch)).get(
         "/api/v0/catalogs",
      );
      expect(res.status).toBe(503);
      expect(res.body.reason).toBe("CATALOG_DATABASE_NOT_CONFIGURED");
   });

   it("answers an admin refusal with its status and reason", async () => {
      const app = createAdminApp(
         catalogs({
            getCatalog: async () => {
               throw new CatalogAdminError(404, "CATALOG_NOT_FOUND", "no");
            },
         }),
         watch,
      );
      const res = await request(app).get("/api/v0/catalogs/ds_x");
      expect(res.status).toBe(404);
      expect(res.body).toEqual({
         code: 404,
         message: "no",
         reason: "CATALOG_NOT_FOUND",
      });
   });

   it("creates with 201, and a PUT answers 201 for a new table and 200 for a replacement", async () => {
      let created = true;
      let ifAbsent: boolean | undefined;
      const app = createAdminApp(
         catalogs({
            createCatalog: async () => ({
               name: "ds_x",
               dataPath: "/d",
               encrypted: true,
               formatVersion: "1.0",
               sizeBytes: 0,
            }),
            putTable: async (_c, _s, _t, _b, absent) => {
               ifAbsent = absent;
               return {
                  table: {
                     schema: "s",
                     name: "t",
                     columns: [],
                     partitionedBy: [],
                  },
                  created,
               };
            },
         }),
         watch,
      );
      expect(
         (await request(app).post("/api/v0/catalogs").send({})).status,
      ).toBe(201);
      const path = "/api/v0/catalogs/ds_x/schemas/s/tables/t";
      expect((await request(app).put(path).send({})).status).toBe(201);
      expect(ifAbsent).toBe(false);
      created = false;
      expect(
         (await request(app).put(path).set("If-None-Match", "*").send({}))
            .status,
      ).toBe(200);
      expect(ifAbsent).toBe(true);
   });

   it("routes a define PUT to the service with its body, If-None-Match and Idempotency-Key as given, and answers its 201", async () => {
      const seen: unknown[] = [];
      const app = createAdminApp(
         catalogs({
            putTable: async (_c, _s, _t, body, absent, key) => {
               seen.push([body, absent, key]);
               return {
                  table: {
                     schema: "s",
                     name: "t",
                     columns: [{ name: "id", type: "BIGINT" }],
                     rowCount: 0,
                     partitionedBy: [],
                  },
                  created: true,
               };
            },
         }),
         watch,
      );
      const path = "/api/v0/catalogs/ds_x/schemas/s/tables/t";
      const body = {
         columnsFrom: { objects: ["gs://b/p/a.parquet"], key: ["id"] },
      };
      const res = await request(app)
         .put(path)
         .set("If-None-Match", "*")
         .send(body);
      expect([res.status, res.body.rowCount]).toEqual([201, 0]);
      await request(app).put(path).set("Idempotency-Key", "k").send(body);
      expect(seen).toEqual([
         [body, true, undefined],
         [body, false, "k"],
      ]);
   });

   it("routes a load POST with the body and Idempotency-Key as given: 201 with a Location for a created load, 200 with none for a no-op, and a refusal's detail", async () => {
      const seen: unknown[] = [];
      let refuse: CatalogAdminError | undefined = undefined;
      let created = true;
      const counts = {
         mode: "merge" as const,
         rowsInserted: 1,
         rowsReplaced: 0,
         rowsUnchanged: 0,
         rowsDeleted: 0,
         rowsStale: 0,
         rowCount: 1,
         cursorMax: null,
      };
      const app = createAdminApp(
         catalogs({
            loadTable: async (c, s, t, body, key) => {
               seen.push([c, s, t, body, key]);
               if (refuse) throw refuse;
               return created
                  ? {
                       load: {
                          ...counts,
                          id: "abc",
                          snapshotId: 7,
                          committedAt: "x",
                       },
                       created: true,
                    }
                  : { load: counts, created: false };
            },
         }),
         watch,
      );
      const path = "/api/v0/catalogs/ds_x/schemas/s/tables/t/loads";
      const body = {
         commitMessage: "nightly",
         mode: "merge",
         key: ["id"],
         objects: ["o"],
      };
      const ok = await request(app)
         .post(path)
         .set("Idempotency-Key", "run-1")
         .send(body);
      expect(ok.status).toBe(201);
      expect(ok.headers.location).toBe("loads/abc");
      // A trailing slash moves the base the reference resolves against.
      for (const suffix of ["", "/"]) {
         const res = await request(app).post(`${path}${suffix}`).send(body);
         expect([
            suffix,
            new URL(res.headers.location, `http://h${path}${suffix}`).pathname,
         ]).toEqual([suffix, `${path}/abc`]);
      }
      seen.length = 1;
      expect(ok.body).toMatchObject({ id: "abc", rowsInserted: 1 });
      expect(seen).toEqual([["ds_x", "s", "t", body, "run-1"]]);
      created = false;
      const noop = await request(app).post(path).send(body);
      expect(noop.status).toBe(200);
      expect(noop.headers.location).toBeUndefined();
      expect(noop.body).not.toHaveProperty("id");
      expect(seen[1]).toEqual(["ds_x", "s", "t", body, undefined]);
      refuse = new CatalogAdminError(
         422,
         "LOAD_DELETE_LIMIT_EXCEEDED",
         "too many",
         {
            wouldDelete: 4,
            rowsBefore: 5,
            maxDeletedRows: 3,
         },
      );
      const refused = await request(app).post(path).send(body);
      expect(refused.status).toBe(422);
      expect(refused.body).toEqual({
         code: 422,
         message: "too many",
         reason: "LOAD_DELETE_LIMIT_EXCEEDED",
         detail: { wouldDelete: 4, rowsBefore: 5, maxDeletedRows: 3 },
      });
      // A refusal's status is the error's own, whatever class it is: 424 reaches the caller unchanged.
      refuse = new CatalogAdminError(424, "LOAD_FILES_LOST", "files gone", {
         id: "abc",
         snapshotId: 7,
      });
      const lost = await request(app).post(path).send(body);
      expect(lost.status).toBe(424);
      expect(lost.body).toEqual({
         code: 424,
         message: "files gone",
         reason: "LOAD_FILES_LOST",
         detail: { id: "abc", snapshotId: 7 },
      });
   });

   it("sends an admin refusal's headers: Retry-After on LOAD_IN_PROGRESS, and none on one that has none", async () => {
      let refuse: CatalogAdminError;
      const app = createAdminApp(
         catalogs({
            loadTable: async () => {
               throw refuse;
            },
         }),
         watch,
      );
      const path = "/api/v0/catalogs/ds_x/schemas/s/tables/t/loads";
      const body = { mode: "merge", key: ["id"], objects: ["o"] };
      refuse = new CatalogAdminError(
         409,
         "LOAD_IN_PROGRESS",
         "still running",
         undefined,
         { "Retry-After": "10" },
      );
      const running = await request(app).post(path).send(body);
      expect(running.status).toBe(409);
      expect(running.headers["retry-after"]).toBe("10");
      expect(running.body).toEqual({
         code: 409,
         message: "still running",
         reason: "LOAD_IN_PROGRESS",
      });
      refuse = new CatalogAdminError(503, "LOAD_BUSY", "busy", {
         cause: "slot",
      });
      const busy = await request(app).post(path).send(body);
      expect(busy.status).toBe(503);
      expect(busy.headers["retry-after"]).toBeUndefined();
      expect(busy.body.detail).toEqual({ cause: "slot" });
   });

   it("routes a compaction: a POST that answers 200 with its counts, and refuses a query parameter before it reaches the service", async () => {
      const seen: unknown[] = [];
      const app = createAdminApp(
         catalogs({
            compactTable: async (c, s, t, body) => {
               seen.push([c, s, t, body]);
               return {
                  filesRewritten: 1,
                  filesMerged: 3,
                  snapshotIds: [7, 8],
               };
            },
         }),
         watch,
      );
      const path = "/api/v0/catalogs/ds_x/schemas/s/tables/t/compactions";
      const done = await request(app).post(path);
      expect([done.status, done.body]).toEqual([
         200,
         { filesRewritten: 1, filesMerged: 3, snapshotIds: [7, 8] },
      ]);
      expect(seen).toEqual([["ds_x", "s", "t", {}]]);
      const extra = await request(app).post(`${path}?threshold=1`);
      expect([extra.status, extra.body.reason]).toEqual([
         400,
         "INVALID_REQUEST",
      ]);
      expect(seen).toHaveLength(1);
   });

   it("routes a load's reads: one by id, and a list with its limit and cursor, refusing a limit outside 1 to 1000", async () => {
      const seen: unknown[] = [];
      const read = { id: "abc", mode: "merge", author: "publisher-admin" };
      const app = createAdminApp(
         catalogs({
            getLoad: async (c, s, t, id) => {
               seen.push(["get", c, s, t, id]);
               if (id === "gone") {
                  throw new CatalogAdminError(404, "LOAD_NOT_FOUND", "no");
               }
               return read as never;
            },
            listLoads: async (c, s, t, limit, after) => {
               seen.push(["list", c, s, t, limit, after]);
               return { items: [read as never], nextCursor: "next" };
            },
         }),
         watch,
      );
      const path = "/api/v0/catalogs/ds_x/schemas/s/tables/t/loads";
      expect((await request(app).get(`${path}/abc`)).body).toEqual(read);
      const gone = await request(app).get(`${path}/gone`);
      expect([gone.status, gone.body.reason]).toEqual([404, "LOAD_NOT_FOUND"]);
      const list = await request(app).get(`${path}?limit=5&after=MQ`);
      expect(list.body).toEqual({ items: [read], nextCursor: "next" });
      await request(app).get(path);
      expect(seen).toEqual([
         ["get", "ds_x", "s", "t", "abc"],
         ["get", "ds_x", "s", "t", "gone"],
         ["list", "ds_x", "s", "t", 5, "MQ"],
         ["list", "ds_x", "s", "t", 100, undefined],
      ]);
      const repeated = await request(app).get(`${path}?after=MQ&after=Mg`);
      expect([repeated.status, repeated.body.reason]).toEqual([
         400,
         "INVALID_REQUEST",
      ]);
      expect(seen).toHaveLength(4);
      for (const limit of ["0", "1001", "1.5", "x", "0x10", "1e2", " 5", ""]) {
         const refused = await request(app).get(
            `${path}?limit=${encodeURIComponent(limit)}`,
         );
         expect([limit, refused.status, refused.body.reason]).toEqual([
            limit,
            400,
            "INVALID_REQUEST",
         ]);
         expect(refused.body.message).toContain(JSON.stringify(limit));
      }
      expect(seen).toHaveLength(4);
   });

   it("routes a schema PUT to 201 or 200, passes If-None-Match, and maps a refusal to its reason", async () => {
      let created = true;
      const seen: unknown[][] = [];
      const app = createAdminApp(
         catalogs({
            createSchema: async (...args: unknown[]) => {
               seen.push(args);
               if (args[1] === "taken") {
                  throw new CatalogAdminError(412, "SCHEMA_EXISTS", "exists");
               }
               if (args[1] === "main") {
                  throw new CatalogAdminError(400, "SCHEMA_RESERVED", "no");
               }
               return { schema: { name: args[1] as string }, created };
            },
         } as unknown as Partial<CatalogAdmin>),
         watch,
      );
      const path = (s: string) => `/api/v0/catalogs/ds_x/schemas/${s}`;
      const made = await request(app).put(path("staging"));
      expect([made.status, made.body]).toEqual([201, { name: "staging" }]);
      expect(seen[0]).toEqual(["ds_x", "staging", {}, false]);
      created = false;
      expect((await request(app).put(path("staging"))).status).toBe(200);
      await request(app).put(path("staging")).set("If-None-Match", "*");
      expect(seen[2][3]).toBe(true);
      const taken = await request(app)
         .put(path("taken"))
         .set("If-None-Match", "*");
      expect([taken.status, taken.body.reason]).toEqual([412, "SCHEMA_EXISTS"]);
      const reserved = await request(app).put(path("main"));
      expect([reserved.status, reserved.body.reason]).toEqual([
         400,
         "SCHEMA_RESERVED",
      ]);
   });

   it("routes a schema DELETE to 204, and maps a refusal to its reason", async () => {
      const dropped: string[][] = [];
      const app = createAdminApp(
         catalogs({
            deleteSchema: async (c: string, s: string) => {
               if (s === "main") {
                  throw new CatalogAdminError(400, "SCHEMA_RESERVED", "no");
               }
               dropped.push([c, s]);
            },
         }),
         watch,
      );
      const res = await request(app).delete(
         "/api/v0/catalogs/ds_x/schemas/old",
      );
      expect([res.status, res.text, dropped]).toEqual([
         204,
         "",
         [["ds_x", "old"]],
      ]);
      const reserved = await request(app).delete(
         "/api/v0/catalogs/ds_x/schemas/main",
      );
      expect([reserved.status, reserved.body.reason]).toEqual([
         400,
         "SCHEMA_RESERVED",
      ]);
   });

   it("lists a catalog's tables across schemas apart from one schema's", async () => {
      const app = createAdminApp(
         catalogs({
            listTables: (async (_c: string, schema?: string) =>
               schema === undefined
                  ? [{ schema: "main", name: "t", sizeBytes: 1 }]
                  : [
                       { name: "t", sizeBytes: 1 },
                    ]) as CatalogAdmin["listTables"],
         }),
         watch,
      );
      expect(
         (await request(app).get("/api/v0/catalogs/ds_x/tables")).body,
      ).toEqual([{ schema: "main", name: "t", sizeBytes: 1 }]);
      expect(
         (await request(app).get("/api/v0/catalogs/ds_x/schemas/main/tables"))
            .body,
      ).toEqual([{ name: "t", sizeBytes: 1 }]);
   });

   type Expiry = Awaited<ReturnType<CatalogAdmin["deleteSnapshots"]>>;
   const expiry = (
      kept: Expiry["kept"],
      fileCleanupError?: Expiry["fileCleanupError"],
   ) => {
      const seen: unknown[] = [];
      const app = createAdminApp(
         catalogs({
            deleteSnapshots: async (c, which) => {
               seen.push([c, which]);
               return {
                  snapshotsExpired: 1,
                  expired: [2],
                  kept,
                  notFound: [4],
                  filesDeleted: 0,
                  fileCleanupError,
               };
            },
         }),
         watch,
      );
      return { app, seen };
   };
   const EXPIRATIONS = "/api/v0/catalogs/ds_x/snapshot-expirations";

   it("routes a snapshot expiration by id: duplicates count once, and what was left comes back", async () => {
      const kept: Expiry["kept"] = [
         { snapshotId: 3, reason: "EXTRACT_GENERATION" },
      ];
      const { app, seen } = expiry(kept);
      const done = await request(app)
         .post(EXPIRATIONS)
         .send({ snapshotIds: [2, 3, 3] });
      expect([done.status, done.body]).toEqual([
         200,
         {
            snapshotsExpired: 1,
            expired: [2],
            kept,
            notFound: [4],
            filesDeleted: 0,
         },
      ]);
      expect(seen).toEqual([["ds_x", { snapshotIds: [2, 3] }]]);
   });

   it("refuses a snapshot expiration with both selectors or neither, a list that is not 1 to 1000 ids, and a query parameter", async () => {
      const { app, seen } = expiry([]);
      const many = Array.from({ length: 1001 }, (_, i) => i);
      for (const bad of [
         {},
         { snapshotIds: [1], olderThan: "2026-01-01T00:00:00Z" },
         { snapshotIds: [1], dryRun: true },
         { olderThan: "yesterday" },
         // `Date` reads these; a cutoff names its time and zone.
         { olderThan: "1" },
         { olderThan: "2026-01-01" },
         { olderThan: "2026-01-01T00:00:00" },
         { olderThan: 5 },
         // `Date` rolls these over into the next month.
         { olderThan: "2026-02-30T00:00:00Z" },
         { olderThan: "2027-02-29T00:00:00Z" },
         { olderThan: "2026-04-31T00:00:00+02:00" },
         { snapshotIds: [] },
         { snapshotIds: [1.5] },
         { snapshotIds: [-1] },
         { snapshotIds: "3" },
         { snapshotIds: [2 ** 53] },
         { snapshotIds: [null] },
         { snapshotIds: many },
         [1],
      ]) {
         const res = await request(app).post(EXPIRATIONS).send(bad);
         expect([bad, res.status, res.body.reason]).toEqual([
            bad,
            400,
            "INVALID_REQUEST",
         ]);
      }
      const query = await request(app)
         .post(`${EXPIRATIONS}?olderThan=2026-01-01T00:00:00Z`)
         .send({ snapshotIds: [2] });
      expect(query.status).toBe(400);
      expect(query.body.message).toContain("in the JSON body");
      // A value with a zone is not told it lacks one.
      for (const [olderThan, zoned] of [
         ["2026-01-01T24:00:00Z", true],
         ["2026-01-01T23:59:60Z", true],
         ["2026-02-30T00:00:00+02:00", true],
         ["2026-01-01 00:00:00Z", true],
         ["9999-12-31T23:59:59-08:00", true],
         ["2026-01-01T00:00:00", false],
         ["2026-01-01", false],
      ] as const) {
         const res = await request(app).post(EXPIRATIONS).send({ olderThan });
         expect([
            olderThan,
            res.status,
            res.body.message?.includes("with a zone"),
         ]).toEqual([olderThan, 400, !zoned]);
      }
      expect(seen).toEqual([]);
      const most = await request(app)
         .post(EXPIRATIONS)
         .send({ snapshotIds: many.slice(0, 1000) });
      expect(most.status).toBe(200);
      // A leap day, and a year before 0000 in UTC, which DuckDB reads.
      for (const olderThan of [
         "2028-02-29T00:00:00Z",
         "0000-01-01T00:00:00+08:00",
      ]) {
         const res = await request(app).post(EXPIRATIONS).send({ olderThan });
         expect([olderThan, res.status]).toEqual([olderThan, 200]);
      }
   });

   it("takes a cutoff by POST or by the deprecated DELETE alias, and answers both the same", async () => {
      const { app, seen } = expiry([{ snapshotId: 9, reason: "LATEST" }]);
      const at = "2026-01-01T00:00:00Z";
      const post = await request(app).post(EXPIRATIONS).send({ olderThan: at });
      const alias = await request(app)
         .delete(`/api/v0/catalogs/ds_x/snapshots?olderThan=${at}`)
         // A body is no selector there.
         .send({ snapshotIds: [5] });
      expect([post.status, alias.status]).toEqual([200, 200]);
      expect(alias.headers.deprecation).toBe("true");
      expect(alias.headers.link).toContain('rel="deprecation"');
      expect(post.headers.deprecation).toBeUndefined();
      expect(alias.body).toEqual(post.body);
      expect(post.body.kept).toEqual([{ snapshotId: 9, reason: "LATEST" }]);
      expect(seen).toEqual([
         ["ds_x", new Date(at)],
         ["ds_x", new Date(at)],
      ]);
   });

   it("answers a failed file cleanup in a 200 by POST, and as an error by the DELETE alias, whose callers read only the counts", async () => {
      const failed = {
         reason: "FILE_CLEANUP_FAILED" as const,
         message: "The snapshots were expired, but the files were not deleted.",
      };
      const { app } = expiry([], failed);
      const at = "2026-01-01T00:00:00Z";
      for (const body of [{ olderThan: at }, { snapshotIds: [2] }]) {
         const post = await request(app).post(EXPIRATIONS).send(body);
         expect([
            post.status,
            post.body.expired,
            post.body.fileCleanupError,
         ]).toEqual([200, [2], failed]);
      }
      const alias = await request(app).delete(
         `/api/v0/catalogs/ds_x/snapshots?olderThan=${at}`,
      );
      expect([alias.status, alias.body]).toEqual([
         500,
         { code: 500, ...failed },
      ]);
      expect(alias.headers.deprecation).toBe("true");
   });

   it("refuses a snapshot delete without a valid olderThan", async () => {
      const app = createAdminApp(catalogs({}), watch);
      for (const query of ["", "?olderThan=9999-12-31T23:59:59-08:00"]) {
         const res = await request(app).delete(
            `/api/v0/catalogs/ds_x/snapshots${query}`,
         );
         expect(res.status).toBe(400);
         expect(res.body.reason).toBe("INVALID_REQUEST");
      }
   });

   it("passes a snapshot list's limit and `before`, and refuses anything but one id", async () => {
      const seen: unknown[] = [];
      const app = createAdminApp(
         catalogs({
            listSnapshots: async (...args) => {
               seen.push(args);
               return [];
            },
         }),
         watch,
      );
      const SNAPSHOTS = "/api/v0/catalogs/ds_x/snapshots";
      await request(app).get(SNAPSHOTS);
      await request(app).get(`${SNAPSHOTS}?before=7&limit=2`);
      await request(app).get(`${SNAPSHOTS}?before=0`);
      expect(seen).toEqual([
         ["ds_x", 100, undefined],
         ["ds_x", 2, 7],
         ["ds_x", 100, 0],
      ]);
      for (const bad of [
         "before=",
         "before=-1",
         "before=1.5",
         "before=abc",
         "before=1&before=2",
         "before[id]=1",
         `before=${2 ** 53}`,
      ]) {
         const res = await request(app).get(`${SNAPSHOTS}?${bad}`);
         expect([bad, res.status, res.body.reason]).toEqual([
            bad,
            400,
            "INVALID_REQUEST",
         ]);
      }
      expect(seen).toHaveLength(3);
   });

   it("serves watch mode as one resource: read, set, turn off", async () => {
      const app = createAdminApp(null, watch);
      const off = await request(app).get("/api/v0/watch-mode");
      expect([off.status, off.body.enabled]).toEqual([200, false]);
      const on = await request(app)
         .put("/api/v0/watch-mode")
         .send({ environmentName: "local" });
      expect(on.status).toBe(200);
      expect(on.body).toMatchObject({
         enabled: true,
         environmentName: "local",
      });
      expect(
         (await request(app).put("/api/v0/watch-mode").send({})).status,
      ).toBe(400);
      expect(
         (
            await request(app)
               .put("/api/v0/watch-mode")
               .send({ environmentName: "missing" })
         ).status,
      ).toBe(404);
      expect((await request(app).delete("/api/v0/watch-mode")).status).toBe(
         204,
      );
      expect((await request(app).get("/api/v0/watch-mode")).body.enabled).toBe(
         false,
      );
   });

   it("no longer serves the main API's watch-mode routes, removed in 0.27.0", async () => {
      const app = buildRouteApp({ watchModeController: watch });
      expect((await request(app).get("/api/v0/watch-mode/status")).status).toBe(
         404,
      );
      for (const path of [
         "/api/v0/watch-mode/start",
         "/api/v0/watch-mode/stop",
      ])
         expect(
            (await request(app).post(path).send({ environmentName: "local" }))
               .status,
         ).toBe(404);
      expect(watched.environmentName).toBe("");
   });

   it("no longer serves the main API's storage routes, removed in 0.27.0", async () => {
      const app = buildRouteApp({});
      const listed = await request(app).get(
         "/api/v0/environments/e/storageDestinations/lake/schemas/main/tables",
      );
      expect(listed.status).toBe(404);
      const cleanup = await request(app)
         .post("/api/v0/environments/e/storageDestinations/lake/fileCleanups")
         .send({});
      expect(cleanup.status).toBe(404);
   });
});

describe("the admin listener's configuration", () => {
   it("sizes the load slots from admin.loadSlots, with a 60 s wait", () => {
      const db = "host=h dbname=d user=a";
      const config = (slots: Record<string, string>) =>
         catalogConfigFrom({
            PUBLISHER_ADMIN_CATALOG_DATABASE: db,
            ...slots,
         })!;
      expect(config({}).loadSlots).toBe(1);
      expect(config({ PUBLISHER_ADMIN_LOAD_SLOTS: "3" }).loadSlots).toBe(3);
      expect(new CatalogAdmin(config({}), "admin-only").slots).toMatchObject({
         capacity: 1,
         waitMillis: 60_000,
      });
      expect(
         new CatalogAdmin(
            config({ PUBLISHER_ADMIN_LOAD_SLOTS: "3" }),
            "admin-only",
         ).slots,
      ).toMatchObject({ capacity: 3, waitMillis: 60_000 });
   });

   it("is null without a catalog database, and reads each storage provider", () => {
      expect(catalogConfigFrom({})).toBeNull();
      const db = "host=h dbname=ducklake user=a password=p";
      expect(
         catalogConfigFrom({ PUBLISHER_ADMIN_CATALOG_DATABASE: db }),
      ).toEqual({ catalogDatabase: db, storage: undefined, loadSlots: 1 });
      expect(
         catalogConfigFrom({
            PUBLISHER_ADMIN_CATALOG_DATABASE: db,
            PUBLISHER_ADMIN_STORAGE_PROVIDER: "gcs",
            PUBLISHER_ADMIN_STORAGE_KEY_ID: "k",
            PUBLISHER_ADMIN_STORAGE_SECRET: "s",
         })?.storage,
      ).toEqual({ gcsConnection: { keyId: "k", secret: "s" } });
      expect(
         catalogConfigFrom({
            PUBLISHER_ADMIN_CATALOG_DATABASE: db,
            PUBLISHER_ADMIN_STORAGE_PROVIDER: "s3_credential_chain",
            PUBLISHER_ADMIN_STORAGE_REGION: "us-east-1",
         })?.storage,
      ).toEqual({
         s3Connection: { provider: "credential_chain", region: "us-east-1" },
      });
   });

   it("fails startup on an S3 endpoint it cannot use, without repeating it", () => {
      const env = {
         PUBLISHER_ADMIN_CATALOG_DATABASE: "host=h",
         PUBLISHER_ADMIN_STORAGE_PROVIDER: "s3",
         PUBLISHER_ADMIN_STORAGE_KEY_ID: "k",
         PUBLISHER_ADMIN_STORAGE_SECRET: "s",
      };
      expect(() =>
         catalogConfigFrom({
            ...env,
            PUBLISHER_ADMIN_STORAGE_ENDPOINT: "https://key:hunter2@minio",
         }),
      ).toThrow(
         "PUBLISHER_ADMIN_STORAGE_ENDPOINT: S3 endpoint must not contain userinfo",
      );
      expect(
         catalogConfigFrom({
            ...env,
            PUBLISHER_ADMIN_STORAGE_ENDPOINT: "http://minio:9000",
         })?.storage?.s3Connection?.endpoint,
      ).toBe("http://minio:9000");
   });

   it("fails startup on a provider it cannot use", () => {
      const db = "host=h";
      expect(() =>
         catalogConfigFrom({
            PUBLISHER_ADMIN_CATALOG_DATABASE: db,
            PUBLISHER_ADMIN_STORAGE_PROVIDER: "azure",
         }),
      ).toThrow(
         'admin.storage.provider from PUBLISHER_ADMIN_STORAGE_PROVIDER: expected one of "s3", "s3_credential_chain", "gcs" or "azure_credential_chain", got "azure"',
      );
      expect(() =>
         catalogConfigFrom({
            PUBLISHER_ADMIN_CATALOG_DATABASE: db,
            PUBLISHER_ADMIN_STORAGE_PROVIDER: "s3",
         }),
      ).toThrow(/needs PUBLISHER_ADMIN_STORAGE_KEY_ID/);
   });

   it("acts as a role through libpq options, in either connection-string form", () => {
      expect(connectionStringAsRole("host=h user=a", "ds_x")).toBe(
         "host=h user=a options=-crole=ds_x",
      );
      expect(connectionStringAsRole("postgres://a@h/db", "ds_x")).toBe(
         "postgres://a@h/db?options=-crole%3Dds_x",
      );
      expect(
         connectionStringAsRole("postgres://a@h/db?sslmode=require", "ds_x"),
      ).toBe("postgres://a@h/db?sslmode=require&options=-crole%3Dds_x");
      expect(connectionStringAsRole("host=h", undefined)).toBe("host=h");
   });

   it("refuses to act as an owner whose name would re-point the connection", () => {
      for (const hostile of [
         "x host=evil.example",
         "x options=-cfoo",
         "a'b",
         "a b",
         "a&host=evil",
      ]) {
         expect(() => connectionStringAsRole("host=h user=a", hostile)).toThrow(
            CatalogAdminError,
         );
      }
      expect(connectionStringAsRole("host=h", "x-ducklake")).toBe(
         "host=h options=-crole=x-ducklake",
      );
   });

   it("refuses a configured connection string that sets its own options", () => {
      for (const db of [
         "host=h options=-cstatement_timeout=5s",
         "postgres://a@h/db?options=-cfoo",
      ]) {
         expect(() =>
            catalogConfigFrom({ PUBLISHER_ADMIN_CATALOG_DATABASE: db }),
         ).toThrow(/must not set `options`/);
      }
   });

   it("fails startup on a connection string the load lock cannot use, without repeating its password", () => {
      for (const db of [
         "service=prod password=hunter2",
         "host=a,b password=hunter2",
         "host=h hostaddr=10.0.0.1 password=hunter2",
      ]) {
         const error = (() => {
            try {
               catalogConfigFrom({ PUBLISHER_ADMIN_CATALOG_DATABASE: db });
            } catch (e) {
               return String(e);
            }
            return "";
         })();
         expect(error).toContain(
            "PUBLISHER_ADMIN_CATALOG_DATABASE: the connection string sets",
         );
         expect(error).not.toContain("hunter2");
      }
   });
});

/** `admin.allowedHosts` in every deployment cell: the name the control plane's client calls. */
const CONTROL_PLANE_ALLOWED_HOSTS = ["publisher-admin"];

const guardedApp = (allowedHosts: readonly string[] = []) =>
   createAdminApp(
      catalogs({ listCatalogs: async () => ({ catalogs: [] }) as never }),
      watch,
      {
         metrics: (_req, res) => {
            res.type("text/plain").send("publisher_up 1\n");
         },
         allowedHosts: resolveAdminAllowedHosts("127.0.0.1", allowedHosts),
      },
   );

/** Sends `payload` over a raw socket to `app`, and returns the response's status and body. */
async function rawRequest(
   app: ReturnType<typeof guardedApp>,
   payload: string,
): Promise<{ status: number; body: string }> {
   const server = app.listen(0, "127.0.0.1");
   await new Promise((resolve) => server.once("listening", resolve));
   try {
      const port = (server.address() as AddressInfo).port;
      const text = await new Promise<string>((resolve, reject) => {
         const socket = connect(port, "127.0.0.1", () => socket.write(payload));
         let received = "";
         socket.on("data", (chunk) => (received += chunk));
         socket.on("end", () => resolve(received));
         socket.on("error", reject);
      });
      return {
         status: Number(/^HTTP\/1\.[01] (\d{3})/.exec(text)?.[1]),
         body: text.slice(text.indexOf("\r\n\r\n") + 4),
      };
   } finally {
      server.close();
      server.closeAllConnections();
   }
}

const CATALOGS = "/api/v0/catalogs";

describe("the admin listener's Host and Origin guard", () => {
   // A ready server answers every probe 200, so a probe's status is exact.
   beforeEach(markReady);
   afterEach(markNotReady);

   it("passes requests with no Origin or Sec-Fetch-Site on any loopback name, in any case and on any port", async () => {
      const app = guardedApp();
      for (const host of [
         "localhost:4050",
         "LOCALHOST",
         "LocalHost:9",
         "127.0.0.1:4050",
         "[::1]:4050",
         "127.0.0.2:4050",
         "127.255.255.254",
         // The URL parser reads a short form as the address it abbreviates.
         "127.1",
      ]) {
         const res = await request(app).get(CATALOGS).set("Host", host);
         expect([host, res.status]).toEqual([host, 200]);
      }
      for (const host of ["128.0.0.1", "126.255.255.255", "127.0.0.1.evil"]) {
         const res = await request(app).get(CATALOGS).set("Host", host);
         expect([host, res.status]).toEqual([host, 403]);
      }
   });

   it("ignores one trailing dot on the request's Host, and not on a name that is not allowed", async () => {
      const app = guardedApp(["publisher-admin"]);
      for (const host of [
         "localhost.:4050",
         "LOCALHOST.",
         "publisher-admin.:4050",
         "Publisher-Admin.",
      ]) {
         const res = await request(app).get(CATALOGS).set("Host", host);
         expect([host, res.status]).toEqual([host, 200]);
      }
      for (const host of [
         "localhost..:4050",
         "evil.example.:4050",
         "publisher-admin..",
         ".",
      ]) {
         const res = await request(app).get(CATALOGS).set("Host", host);
         expect([host, res.status, res.body.reason]).toEqual([
            host,
            403,
            "HOST_NOT_ALLOWED",
         ]);
      }
   });

   it("passes a same-origin browser request and Sec-Fetch-Site: none", async () => {
      const app = guardedApp();
      const same = await request(app)
         .get(CATALOGS)
         .set("Host", "localhost:4050")
         .set("Origin", "http://localhost:4050")
         .set("Sec-Fetch-Site", "same-origin");
      expect(same.status).toBe(200);
      const none = await request(app)
         .get(CATALOGS)
         .set("Host", "localhost:4050")
         .set("Sec-Fetch-Site", "none");
      expect(none.status).toBe(200);
   });

   it("refuses a request that is not same-origin with 403 CROSS_ORIGIN_REFUSED", async () => {
      const app = guardedApp();
      const cases: [string, Record<string, string>][] = [
         ["a same-site origin", { Origin: "http://localhost:3000" }],
         ["same-site with no Origin", { "Sec-Fetch-Site": "same-site" }],
         ["cross-site", { "Sec-Fetch-Site": "cross-site" }],
         ["an empty Sec-Fetch-Site", { "Sec-Fetch-Site": "" }],
         ["Origin: null", { Origin: "null" }],
         ["a garbage Origin", { Origin: "not a url" }],
         ["a wrong scheme", { Origin: "https://localhost:4050" }],
      ];
      for (const [label, headers] of cases) {
         const res = await request(app)
            .get(CATALOGS)
            .set("Host", "localhost:4050")
            .set(headers);
         expect([label, res.status, res.body.reason]).toEqual([
            label,
            403,
            "CROSS_ORIGIN_REFUSED",
         ]);
         expect(res.body.code).toBe(403);
      }
   });

   it("refuses a DNS-rebound Host with 403 HOST_NOT_ALLOWED even when Origin and Sec-Fetch-Site agree", async () => {
      const res = await request(guardedApp())
         .get(CATALOGS)
         .set("Host", "evil.example:4050")
         .set("Origin", "http://evil.example:4050")
         .set("Sec-Fetch-Site", "same-origin");
      expect(res.status).toBe(403);
      expect(res.body.reason).toBe("HOST_NOT_ALLOWED");
      expect(res.body.message).toContain("admin.allowedHosts");
      expect(res.body.message).toContain("PUBLISHER_ADMIN_ALLOWED_HOSTS");
   });

   it("answers a refused Host with the same message whatever the Host says", async () => {
      const messages = new Set<string>();
      for (const host of ["evil.example:4050", `${"a".repeat(500)}.example`]) {
         const res = await request(guardedApp())
            .get(CATALOGS)
            .set("Host", host);
         expect([host.length, res.status]).toEqual([host.length, 403]);
         expect(res.body.message).not.toContain("example");
         messages.add(res.body.message);
      }
      expect(messages.size).toBe(1);
   });

   it("does not take the Host from X-Forwarded-Host", async () => {
      const res = await request(guardedApp())
         .get(CATALOGS)
         .set("Host", "evil.example")
         .set("X-Forwarded-Host", "localhost");
      expect([res.status, res.body.reason]).toEqual([403, "HOST_NOT_ALLOWED"]);
   });

   it("refuses a Host that only parses as loopback through its userinfo, path or scheme", async () => {
      for (const host of [
         "evil.example@localhost",
         "localhost/x",
         "localhost?x",
         "http://localhost",
      ]) {
         const res = await request(guardedApp())
            .get(CATALOGS)
            .set("Host", host);
         expect([host, res.status]).toEqual([host, 403]);
      }
   });

   it("refuses an unlisted Host on a widened listener: a service name, a pod IP and 0.0.0.0", async () => {
      for (const host of [
         "publisher-admin:4050",
         "10.0.0.5:4050",
         "0.0.0.0:4050",
      ]) {
         const res = await request(guardedApp())
            .get(CATALOGS)
            .set("Host", host);
         expect([host, res.status, res.body.reason]).toEqual([
            host,
            403,
            "HOST_NOT_ALLOWED",
         ]);
      }
   });

   it("answers the control plane's Host on any port and in any case, and no other name near it", async () => {
      const app = guardedApp(CONTROL_PLANE_ALLOWED_HOSTS);
      for (const host of [
         "publisher-admin:4050",
         "publisher-admin:9999",
         "publisher-admin",
         "Publisher-Admin:4050",
         "PUBLISHER-ADMIN",
         "localhost:4050",
      ]) {
         const res = await request(app).get(CATALOGS).set("Host", host);
         expect([host, res.status]).toEqual([host, 200]);
      }
      for (const host of [
         "publisher-admin.evil.example:4050",
         "xpublisher-admin:4050",
         "publisher:4050",
      ]) {
         const res = await request(app).get(CATALOGS).set("Host", host);
         expect([host, res.status]).toEqual([host, 403]);
      }
   });

   it("answers the control plane's client exactly: its Host and a traceparent, with no Origin", async () => {
      const res = await request(guardedApp(CONTROL_PLANE_ALLOWED_HOSTS))
         .get(CATALOGS)
         .set("Host", "publisher-admin:4050")
         .set(
            "traceparent",
            "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
         );
      expect(res.status).toBe(200);
   });

   it("normalizes configured entries the way it normalizes the Host", async () => {
      const named = await request(guardedApp(["Host.Docker.Internal"]))
         .get(CATALOGS)
         .set("Host", "HOST.docker.internal:4050");
      expect(named.status).toBe(200);
      const v6 = await request(guardedApp(["[::ffff:1.2.3.4]"]))
         .get(CATALOGS)
         .set("Host", "[::ffff:102:304]:4050");
      expect(v6.status).toBe(200);
   });

   it("refuses a missing or empty Host over a raw socket, and HTTP/1.0 with none", async () => {
      const app = guardedApp();
      const cases: [string, string, number][] = [
         // The HTTP parser itself refuses an HTTP/1.1 request with no Host, before any middleware.
         [
            "no Host",
            "GET /api/v0/catalogs HTTP/1.1\r\nConnection: close\r\n\r\n",
            400,
         ],
         [
            "an empty Host",
            "GET /api/v0/catalogs HTTP/1.1\r\nHost:\r\nConnection: close\r\n\r\n",
            403,
         ],
         [
            "HTTP/1.0 with no Host",
            "GET /api/v0/catalogs HTTP/1.0\r\n\r\n",
            403,
         ],
      ];
      for (const [label, payload, status] of cases) {
         const res = await rawRequest(app, payload);
         expect([label, res.status]).toEqual([label, status]);
      }
   });

   it("answers header-less probes and scrapes on a pod-IP Host", async () => {
      const app = guardedApp();
      for (const path of ["/health", "/health/liveness", "/metrics"]) {
         const res = await request(app).get(path).set("Host", "10.1.2.3:8080");
         expect([path, res.status]).toEqual([path, 200]);
      }
      const readiness = await request(app)
         .get("/health/readiness")
         .set("Host", "10.1.2.3:8080");
      expect(readiness.status).toBe(200);
   });

   it("refuses a header-less probe or scrape on a DNS name that is not allowed, as a rebinding page over plain http sends it", async () => {
      const app = guardedApp(["publisher-admin"]);
      for (const path of [
         "/health",
         "/health/readiness?strict=true",
         "/HEALTH/liveness",
         "/metrics",
      ]) {
         const res = await request(app)
            .get(path)
            .set("Host", "evil.example:4050");
         expect([path, res.status, res.body.reason]).toEqual([
            path,
            403,
            "HOST_NOT_ALLOWED",
         ]);
         for (const host of [
            "10.0.0.5:4050",
            "[fd00::5]:4050",
            "localhost:4050",
            "publisher-admin:4050",
         ]) {
            const served = await request(app).get(path).set("Host", host);
            expect([path, host, served.status]).toEqual([path, host, 200]);
         }
      }
   });

   it("applies the listener's checks to a probe or scrape that carries a browser header", async () => {
      const app = guardedApp();
      for (const path of [
         "/health",
         "/health/liveness",
         "/health/readiness?strict=true",
         "/metrics",
         // Express routes these to the same endpoints.
         "/HEALTH",
         "/Health/liveness",
         "/HEALTH/readiness?strict=true",
         "/METRICS",
         "/health/",
      ]) {
         for (const headers of [
            { Origin: "http://evil.example:4050" },
            { "Sec-Fetch-Site": "same-origin" },
         ]) {
            const res = await request(app)
               .get(path)
               .set("Host", "evil.example:4050")
               .set(headers);
            expect([path, res.status, res.body.reason]).toEqual([
               path,
               403,
               "HOST_NOT_ALLOWED",
            ]);
         }
         const loopback = await request(app)
            .get(path)
            .set("Host", "localhost:4050")
            .set("Sec-Fetch-Site", "same-origin");
         expect([path, loopback.status]).toEqual([path, 200]);
         const crossOrigin = await request(app)
            .get(path)
            .set("Host", "localhost:4050")
            .set("Origin", "http://localhost:3000");
         expect([path, crossOrigin.status, crossOrigin.body.reason]).toEqual([
            path,
            403,
            "CROSS_ORIGIN_REFUSED",
         ]);
      }
   });

   it("sends a path that only starts like a probe's through the whole chain, so its refusal is access-logged", async () => {
      const info = spyOn(logger, "info").mockImplementation(
         (() => {}) as never,
      );
      try {
         const res = await request(guardedApp())
            .get("/healthz")
            .set("Host", "evil.example:4050")
            .set("Sec-Fetch-Site", "same-origin");
         expect([res.status, res.body.reason]).toEqual([
            403,
            "HOST_NOT_ALLOWED",
         ]);
         expect(
            info.mock.calls.map((call) => (call as unknown[])[0]),
         ).toContain("GET /healthz");
      } finally {
         info.mockRestore();
      }
   });

   it("logs a refused probe under its full path", async () => {
      const warn = spyOn(logger, "warn").mockImplementation(
         (() => {}) as never,
      );
      try {
         await request(guardedApp())
            .get("/health/readiness")
            .set("Host", "evil.example:4050")
            .set("Sec-Fetch-Site", "same-origin");
         expect(warn.mock.calls.map((call) => (call as unknown[])[1])).toEqual([
            expect.objectContaining({
               path: "/health/readiness",
               status: 403,
            }),
         ]);
      } finally {
         warn.mockRestore();
      }
   });

   it("refuses a Host with whitespace inside it, which the URL parser would strip", async () => {
      const res = await request(guardedApp())
         .get(CATALOGS)
         .set("Host", "local\thost");
      expect([res.status, res.body.reason]).toEqual([403, "HOST_NOT_ALLOWED"]);
   });

   it("takes the Origin's scheme from the socket, not from X-Forwarded-Proto", async () => {
      const app = guardedApp();
      app.set("trust proxy", true);
      const res = await request(app)
         .get(CATALOGS)
         .set("Host", "localhost:4050")
         .set("Origin", "https://localhost:4050")
         .set("X-Forwarded-Proto", "https");
      expect([res.status, res.body.reason]).toEqual([
         403,
         "CROSS_ORIGIN_REFUSED",
      ]);
   });

   it("sends frame-ancestors 'none' and no CORS header on a pass, a refusal and a cross-origin preflight", async () => {
      const app = guardedApp();
      const responses = [
         await request(app).get(CATALOGS),
         await request(app).get(CATALOGS).set("Host", "evil.example"),
         await request(app)
            .options(CATALOGS)
            .set("Origin", "http://localhost:3000")
            .set("Access-Control-Request-Method", "POST"),
      ];
      expect(responses.map((r) => r.status)).toEqual([200, 403, 403]);
      for (const res of responses) {
         expect(res.headers["content-security-policy"]).toBe(
            "frame-ancestors 'none'",
         );
         expect(
            Object.keys(res.headers).filter((h) =>
               h.startsWith("access-control-allow"),
            ),
         ).toEqual([]);
      }
   });

   it("refuses a cross-origin POST with an oversized body as 403, before the body is read", async () => {
      const warn = spyOn(logger, "warn").mockImplementation(
         (() => {}) as never,
      );
      // Declare a 2 MB body and send none of it: the 403 can only arrive if
      // the guard answered without reading the body. Sending the body would
      // race the guard's close, which a client sees as EPIPE (macOS) or
      // ECONNRESET (Windows) before it reads the response.
      const server = guardedApp().listen(0, "127.0.0.1");
      await new Promise((resolve) => server.once("listening", resolve));
      try {
         const port = (server.address() as AddressInfo).port;
         const text = await new Promise<string>((resolve, reject) => {
            const socket = connect(port, "127.0.0.1", () =>
               socket.write(
                  [
                     `POST ${CATALOGS} HTTP/1.1`,
                     `Host: 127.0.0.1:${port}`,
                     "Origin: http://localhost:3000",
                     "Content-Type: application/json",
                     "Content-Length: 2000000",
                     "",
                     "",
                  ].join("\r\n"),
               ),
            );
            let received = "";
            const finish = () => {
               socket.destroy();
               resolve(received);
            };
            socket.on("data", (chunk) => {
               received += chunk;
               const split = received.indexOf("\r\n\r\n");
               if (split < 0) return;
               const length = /\r\ncontent-length: *(\d+)/i.exec(
                  received.slice(0, split),
               )?.[1];
               if (
                  length !== undefined &&
                  Buffer.byteLength(received.slice(split + 4)) >= Number(length)
               ) {
                  finish();
               }
            });
            socket.on("end", finish);
            socket.on("error", reject);
            // A guard that waited for the body would never answer; fail with
            // that reason, inside the test's own timeout, so `finally` runs.
            socket.setTimeout(2000, () => {
               socket.destroy();
               reject(
                  new Error(
                     "no response before the body was sent: the guard is reading the body",
                  ),
               );
            });
         });
         const split = text.indexOf("\r\n\r\n");
         expect([
            Number(/^HTTP\/1\.[01] (\d{3})/.exec(text)?.[1]),
            JSON.parse(text.slice(split + 4)).reason,
         ]).toEqual([403, "CROSS_ORIGIN_REFUSED"]);
         expect(warn.mock.calls.map((call) => (call as unknown[])[1])).toEqual([
            expect.objectContaining({ path: CATALOGS, status: 403 }),
         ]);
      } finally {
         server.close();
         server.closeAllConnections();
         warn.mockRestore();
      }
   });

   it("fails construction on an entry outside the grammar", () => {
      for (const entry of [
         "host:4050",
         "http://x",
         "*.x",
         ".x",
         "x.",
         "",
         "a/b",
         "[::1",
         // The URL parser would read these as other addresses.
         "10.0.5",
         "0",
         "0x7f000001",
      ]) {
         expect(() => guardedApp([entry])).toThrow(/admin\.allowedHosts/);
         expect(() => resolveAdminAllowedHosts("127.0.0.1", [entry])).toThrow(
            /admin\.allowedHosts/,
         );
      }
   });

   it("returns the entries normalized, for the callers to pass on", () => {
      expect(
         resolveAdminAllowedHosts("127.0.0.1", ["Publisher-Admin", "10.0.0.5"]),
      ).toEqual(["publisher-admin", "10.0.0.5"]);
   });

   it("accepts hostnames with underscores, IPv4 and bracketed IPv6", () => {
      expect(() =>
         guardedApp(["my_host", "a.b-c.d", "10.0.0.5", "[fd00::1]"]),
      ).not.toThrow();
   });

   it("warns once when the listener is widened and no host is listed, and not otherwise", () => {
      const warn = spyOn(logger, "warn").mockImplementation(
         (() => {}) as never,
      );
      try {
         resolveAdminAllowedHosts("127.0.0.1", []);
         resolveAdminAllowedHosts("localhost", []);
         resolveAdminAllowedHosts("::1", []);
         resolveAdminAllowedHosts("[::1]", []);
         resolveAdminAllowedHosts("0.0.0.0", ["publisher-admin"]);
         expect(warn).not.toHaveBeenCalled();
         resolveAdminAllowedHosts("0.0.0.0", []);
         expect(warn).toHaveBeenCalledTimes(1);
         // The guard answers every 127.x Host, so such a bind needs no list.
         resolveAdminAllowedHosts("127.0.0.2", []);
         expect(warn).toHaveBeenCalledTimes(1);
         expect(String(warn.mock.calls[0]?.[0])).toContain(
            "PUBLISHER_ADMIN_ALLOWED_HOSTS",
         );
      } finally {
         warn.mockRestore();
      }
   });
});
