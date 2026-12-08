// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import request from "supertest";
import type { MaterializationController } from "../controller/materialization.controller";
import { DEFAULT_MATERIALIZATION_LIST_LIMIT } from "../route_params";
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

   it("asks for the default page when no limit is asked for", async () => {
      const { app: a, seen } = app();
      expect((await request(a).get(LIST)).status).toBe(200);
      expect((seen[0] as { limit?: number }).limit).toBe(
         DEFAULT_MATERIALIZATION_LIST_LIMIT,
      );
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

   it("reads an empty limit as unset, as an absent one", async () => {
      const { app: a, seen } = app();
      expect((await request(a).get(`${LIST}?limit=`)).status).toBe(200);
      expect((seen[0] as { limit?: number }).limit).toBe(
         DEFAULT_MATERIALIZATION_LIST_LIMIT,
      );
   });

   it("refuses a repeated limit", async () => {
      const { app: a } = app();
      expect((await request(a).get(`${LIST}?limit=1&limit=2`)).status).toBe(
         400,
      );
   });
});
