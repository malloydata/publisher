// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A REST query body is untyped JSON. A `query`, `sourceName` or `queryName`
 * that is not a string is the caller's mistake: it answers 400 naming the
 * field, on the query route and on its legacy `/projects` alias, rather than
 * the 500 it answered when the value reached the model. MCP types these
 * through its schema.
 */

import { describe, expect, it } from "bun:test";
import sinon from "sinon";
import request from "supertest";
import { QueryController } from "../controller/query.controller";
import { QuerySlots } from "../service/query/query_concurrency";
import type { PackageLookup } from "../service/server_root/environment_ports";
import { API_PREFIX, buildRouteApp } from "../test_helpers/route_app";
import { fakeOf } from "../test_helpers/store_fakes";
import { QueryUseCase } from "../usecases/query";

const getEnvironment = sinon.stub().rejects(new Error("not reached"));
const querySlots = new QuerySlots();
const app = buildRouteApp({
   querySlots,
   queryController: new QueryController(
      new QueryUseCase(fakeOf<PackageLookup>({ getEnvironment }), querySlots),
   ),
});

const ROUTES = [
   `${API_PREFIX}/environments/env/packages/pkg/models/m.malloy/query`,
   `${API_PREFIX}/projects/env/packages/pkg/models/m.malloy/query`,
];

describe("a non-string query field answers 400", () => {
   for (const route of ROUTES) {
      it.each([
         ["query", { query: { text: "run: s -> { group_by: a }" } }],
         ["query", { query: 42 }],
         ["sourceName", { sourceName: ["s"], queryName: "q" }],
         ["queryName", { queryName: { name: "q" } }],
      ])(`POST ${route} with a non-string %s`, async (field, body) => {
         const res = await request(app).post(route).send(body);
         expect(res.status).toBe(400);
         expect(res.body.message).toBe(`${field} must be a string`);
         expect(getEnvironment.called).toBe(false);
      });
   }
});

describe("a request's own timeoutMs, on both query routes alike", () => {
   for (const route of ROUTES) {
      it(`POST ${route} with a timeoutMs over the cap answers 400 naming it`, async () => {
         const res = await request(app).post(route).send({
            query: "run: s -> { group_by: a }",
            timeoutMs: 999_999_999,
         });
         expect(res.status).toBe(400);
         expect(res.body.message).toContain("query.maxTimeoutMs");
         expect(getEnvironment.called).toBe(false);
      });
   }

   it("is passed to the query by the legacy route as by the environments route", async () => {
      const seen: (number | undefined)[] = [];
      const controller = new QueryController(
         new QueryUseCase(
            fakeOf<PackageLookup>({ getEnvironment }),
            querySlots,
         ),
      );
      sinon.stub(controller, "getQuery").callsFake(async (args) => {
         seen.push((args as { timeoutMs?: number }).timeoutMs);
         return { result: "[]" } as never;
      });
      const recording = buildRouteApp({
         querySlots,
         queryController: controller,
      });
      for (const route of ROUTES) {
         await request(recording)
            .post(route)
            .send({ query: "run: s -> { group_by: a }", timeoutMs: 1_000 });
      }
      expect(seen).toEqual([1_000, 1_000]);
   });
});

describe("a legacy query refused for its timeoutMs", () => {
   it("writes its access record, as the environments route does", async () => {
      const controller = new QueryController(
         new QueryUseCase(
            fakeOf<PackageLookup>({ getEnvironment }),
            querySlots,
         ),
      );
      const recorded = sinon.stub(controller, "recordRefusal").resolves();
      const recording = buildRouteApp({
         querySlots,
         queryController: controller,
      });
      const res = await request(recording)
         .post(ROUTES[1])
         .send({ query: "run: s -> { group_by: a }", timeoutMs: null });
      expect(res.status).toBe(400);
      expect(recorded.callCount).toBe(1);
   });
});
