// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `GET …/materializations` answers one page of summaries: the newest 100 runs
 * when no `limit` is asked for, and no run's `manifest`, which the per-run read
 * carries in full. The runs are real rows in a real store, so the page is the
 * store's own ordering and slicing, and both the `/environments` and the
 * legacy `/projects` route are held to it.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import request from "supertest";
import { MaterializationController } from "../controller/materialization.controller";
import {
   serviceOverEnvironment,
   UNVERSIONED_ENVIRONMENT,
} from "../test_helpers/materialization_service_harness";
import { API_PREFIX, buildRouteApp } from "../test_helpers/route_app";
import {
   disposeTempStorage,
   openTempStorage,
   type TempStorage,
} from "../test_helpers/temp_storage";
import type { BuildManifestResult } from "../service/materialization/domain/types";
import type { Environment } from "../service/environment";

const ENV = "my-env";
const PKG = "pkg";
const RUNS = 120;
const BASE = `${API_PREFIX}/environments/${ENV}/packages/${PKG}/materializations`;
const LEGACY = `${API_PREFIX}/projects/${ENV}/packages/${PKG}/materializations`;

let storage: TempStorage;
let app: ReturnType<typeof buildRouteApp>;
/** Run ids, oldest first: `ids[i]` was created i seconds after `ids[0]`. */
const ids: string[] = [];

beforeAll(async () => {
   storage = await openTempStorage("materializations-default-page-", {
      id: "env-1",
      name: ENV,
   });
   const start = Date.parse("2026-12-01T00:00:00Z");
   for (let i = 0; i < RUNS; i++) {
      const run = await storage.repo.createMaterialization(
         "env-1",
         PKG,
         "MANIFEST_FILE_READY",
         { trigger: "on_demand", sequence: i },
      );
      await storage.repo.updateMaterialization(run.id, {
         manifest: {
            entries: { [`src-${i}`]: { tableName: `t_${i}` } },
         } as unknown as BuildManifestResult,
      });
      // Distinct, known creation times: the order is the test's, not the clock's.
      await storage.db.run(
         "UPDATE materializations SET created_at = ? WHERE id = ?",
         [new Date(start + i * 1000).toISOString(), run.id],
      );
      ids.push(run.id);
   }
   const service = serviceOverEnvironment(
      () => storage.repo,
      () => ({ ...UNVERSIONED_ENVIRONMENT }) as unknown as Environment,
   );
   app = buildRouteApp({
      materializationController: new MaterializationController(service),
   });
});

afterAll(async () => {
   await disposeTempStorage(storage);
});

const idsOf = (body: { id: string }[]) => body.map((row) => row.id);

describe.each([
   ["/environments", BASE],
   ["/projects (legacy)", LEGACY],
])("GET %s …/materializations default page", (_name, url) => {
   it("returns the newest 100 runs when no limit is asked for", async () => {
      const res = await request(app).get(url);
      expect(res.status).toBe(200);
      expect(res.body).toHaveLength(100);
      expect(idsOf(res.body)).toEqual(ids.slice(-100).reverse());
   });

   it("lets an explicit limit past the default", async () => {
      const res = await request(app).get(`${url}?limit=150`);
      expect(res.status).toBe(200);
      expect(idsOf(res.body)).toEqual([...ids].reverse());
   });

   it("pages by limit and offset as before", async () => {
      const res = await request(app).get(`${url}?limit=5&offset=100`);
      expect(res.status).toBe(200);
      expect(idsOf(res.body)).toEqual(ids.slice(0, 20).reverse().slice(0, 5));
   });

   it("applies the default page to an offset with no limit", async () => {
      const res = await request(app).get(`${url}?offset=90`);
      expect(res.status).toBe(200);
      expect(idsOf(res.body)).toEqual(ids.slice(0, 30).reverse());
   });

   it("carries no manifest on a list row", async () => {
      const res = await request(app).get(`${url}?limit=3`);
      expect(res.status).toBe(200);
      for (const row of res.body) {
         expect("manifest" in row).toBe(false);
         expect(row.metadata).toMatchObject({ trigger: "on_demand" });
      }
   });
});

describe("GET …/materializations/{materializationId}", () => {
   it("still returns the run's manifest in full", async () => {
      const list = await request(app).get(`${BASE}?limit=1`);
      const newest = list.body[0];
      expect("manifest" in newest).toBe(false);
      const res = await request(app).get(`${BASE}/${newest.id}`);
      expect(res.status).toBe(200);
      expect(res.body.manifest).toEqual({
         entries: { [`src-${RUNS - 1}`]: { tableName: `t_${RUNS - 1}` } },
      });
   });
});
