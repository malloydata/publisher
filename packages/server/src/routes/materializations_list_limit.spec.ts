// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import request from "supertest";
import type { MaterializationController } from "../controller/materialization.controller";
import { API_PREFIX, buildRouteApp } from "../test_helpers/route_app";

function app() {
   const seen: unknown[] = [];
   const materializationController = {
      listMaterializations: async (
         _e: string,
         _p: string,
         options: unknown,
      ) => {
         seen.push(options);
         return [];
      },
   } as unknown as MaterializationController;
   return { seen, app: buildRouteApp({ materializationController }) };
}

const LIST = `${API_PREFIX}/environments/env/packages/pkg/materializations`;

describe("GET …/materializations ?limit", () => {
   it("passes a whole number from 1 up through as the page size", async () => {
      const { app: a, seen } = app();
      const res = await request(a).get(`${LIST}?limit=5&offset=2`);
      expect(res.status).toBe(200);
      expect(seen[0]).toMatchObject({ limit: 5, offset: 2 });
   });

   it("leaves the page unset when no limit is asked for", async () => {
      const { app: a, seen } = app();
      expect((await request(a).get(LIST)).status).toBe(200);
      expect((seen[0] as { limit?: number }).limit).toBeUndefined();
   });

   for (const bad of ["abc", "0", "-1", "1.5", "5x", "NaN"]) {
      it(`refuses limit=${JSON.stringify(bad)} with a 400 rather than an unbounded or empty list`, async () => {
         const { app: a, seen } = app();
         const res = await request(a).get(`${LIST}?limit=${bad}`);
         expect(res.status).toBe(400);
         expect(res.body.message).toContain("limit");
         expect(seen).toHaveLength(0);
      });
   }

   it("refuses an empty limit with a 400 quoting it", async () => {
      const { app: a, seen } = app();
      const res = await request(a).get(`${LIST}?limit=`);
      expect(res.status).toBe(400);
      expect(res.body.message).toContain('""');
      expect(seen).toHaveLength(0);
   });

   it("refuses a repeated limit", async () => {
      const { app: a } = app();
      expect((await request(a).get(`${LIST}?limit=1&limit=2`)).status).toBe(
         400,
      );
   });
});

describe("GET …/materializations ?offset", () => {
   it("reads an absent offset as the first page", async () => {
      const { app: a, seen } = app();
      expect((await request(a).get(LIST)).status).toBe(200);
      expect((seen[0] as { offset?: number }).offset).toBeUndefined();
   });

   it("refuses an empty offset with a 400 quoting it", async () => {
      const { app: a, seen } = app();
      const res = await request(a).get(`${LIST}?offset=`);
      expect(res.status).toBe(400);
      expect(res.body.message).toContain('""');
      expect(seen).toHaveLength(0);
   });

   it("passes zero through", async () => {
      const { app: a, seen } = app();
      expect((await request(a).get(`${LIST}?offset=0`)).status).toBe(200);
      expect(seen[0]).toMatchObject({ offset: 0 });
   });

   for (const bad of ["abc", "-1", "1.5", "5x", "0x10", "1e2", " 5"]) {
      it(`refuses offset=${JSON.stringify(bad)} with a 400 quoting it, rather than the first page`, async () => {
         const { app: a, seen } = app();
         const res = await request(a).get(
            `${LIST}?offset=${encodeURIComponent(bad)}`,
         );
         expect(res.status).toBe(400);
         expect(res.body.message).toContain(JSON.stringify(bad));
         expect(seen).toHaveLength(0);
      });
   }

   it("refuses a repeated offset", async () => {
      const { app: a } = app();
      expect((await request(a).get(`${LIST}?offset=1&offset=2`)).status).toBe(
         400,
      );
   });
});
