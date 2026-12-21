// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Makes the compile / sqlSource admission claim behavioural instead of textual.
 *
 * `/sqlQuery` and `/sqlTemporaryTable` pass through
 * `QuerySlots.middleware`, which caps concurrent work at
 * PUBLISHER_MAX_CONCURRENT_QUERIES so a flood cannot saturate the pod. `/compile`
 * and both `/sqlSource` routes reach the same controllers -- compile resolves
 * source schemas against the connection, sqlSource runs a live introspection --
 * but were registered without it, so a flood of either bypassed the cap its
 * sibling query routes enforce.
 *
 * This mounts the real route table with only the controllers stubbed and
 * asserts the behaviour: with the cap at 1, a second request that arrives while
 * the first is still in flight is refused with 503. It then pins exactly which
 * routes carry the gate, read from the registered route table. The model
 * query routes take their slot in the query use case, once the model
 * resolves (routes/query_slot_admission.spec.ts).
 */

import { afterEach, describe, expect, it } from "bun:test";
import { readFileSync } from "fs";
import { join } from "path";
import express from "express";
import request from "supertest";

import { QueryTimeoutError } from "./errors";
import { raceStatementAbort } from "./service/connections/statement_cancel";
import { buildRouteApp, registeredRoutes } from "./test_helpers/route_app";
import { installSettings } from "./test_helpers/settings_env";

/**
 * Puts back the settings a case installed, so a cap set here cannot leak into
 * another file.
 */
let restoreSettings: (() => void) | undefined;

/** Install the concurrency cap for this case, before its app is built. */
function installCap(cap: string): void {
   restoreSettings?.();
   restoreSettings = installSettings({
      env: { PUBLISHER_MAX_CONCURRENT_QUERIES: cap },
   }).restore;
}

afterEach(() => {
   restoreSettings?.();
   restoreSettings = undefined;
});

/** A promise plus the handle that settles it, so a request can be held open. */
function deferred<T>(): { promise: Promise<T>; resolve: (value: T) => void } {
   let resolve!: (value: T) => void;
   const promise = new Promise<T>((r) => {
      resolve = r;
   });
   return { promise, resolve };
}

/** The real routes, with the compile controller parked until `hold` settles. */
function compileApp(hold: Promise<unknown>): express.Express {
   return buildRouteApp({
      compileController: {
         compile: async () => {
            await hold;
            return { problems: [] } as never;
         },
      },
   });
}

/** The real routes, with sqlSource parked until `hold` settles. */
function sqlSourceApp(hold: Promise<unknown>): express.Express {
   return buildRouteApp({
      connectionController: {
         getConnectionSqlSource: async () => {
            await hold;
            return { source: "{}" } as never;
         },
      },
   });
}

const COMPILE_PATH =
   "/api/v0/environments/analytics/packages/ecommerce/models/ecommerce.malloy/compile";
const SQL_SOURCE_PATH =
   "/api/v0/environments/analytics/connections/warehouse/sqlSource";

/**
 * Drive one route with the cap at 1: hold the first request inside the
 * controller, send a second, and report what the second got.
 */
async function secondRequestStatusWhileFirstIsInFlight(
   buildApp: (hold: Promise<unknown>) => express.Express,
   path: string,
   body: Record<string, unknown>,
): Promise<{ second: number; first: number }> {
   installCap("1");
   const gate = deferred<void>();
   const app = buildApp(gate.promise);

   // `.end()` starts the request without awaiting it, so the first can sit inside
   // the controller holding its slot while the second is sent.
   const first = new Promise<number>((resolve, reject) => {
      request(app)
         .post(path)
         .send(body)
         .end((err, res) => (err ? reject(err) : resolve(res.status)));
   });

   // Yield until the first request is actually in the handler; without this the
   // second could win the race and pass for the wrong reason.
   await new Promise((r) => setTimeout(r, 100));

   const second = await request(app).post(path).send(body);
   gate.resolve();

   return { second: second.status, first: await first };
}

describe("compile and sqlSource are admission-controlled", () => {
   it("refuses a second concurrent compile with 503 when the cap is 1", async () => {
      const { second, first } = await secondRequestStatusWhileFirstIsInFlight(
         compileApp,
         COMPILE_PATH,
         { source: "run: 1 -> { select: one is 1 }" },
      );
      expect(first, "the held request should still succeed once released").toBe(
         200,
      );
      expect(
         second,
         "a second compile arriving while the cap is full must be refused, not queued or served",
      ).toBe(503);
   });

   it("refuses a second concurrent sqlSource with 503 when the cap is 1", async () => {
      const { second, first } = await secondRequestStatusWhileFirstIsInFlight(
         sqlSourceApp,
         SQL_SOURCE_PATH,
         { sqlStatement: "SELECT 1" },
      );
      expect(first, "the held request should still succeed once released").toBe(
         200,
      );
      expect(
         second,
         "a second sqlSource arriving while the cap is full must be refused, not queued or served",
      ).toBe(503);
   });

   it("keeps a timed-out sqlSource's slot until its describe settles, though it answered", async () => {
      // A describe the driver cannot cancel, answered at the deadline as the
      // controller does (raceStatementAbort), while the database runs on.
      installCap("1");
      const describe = deferred<void>();
      const app = buildRouteApp({
         connectionController: {
            getConnectionSqlSource: async () => {
               const deadline = new AbortController();
               const answer = raceStatementAbort(deadline.signal, async () => {
                  await describe.promise;
                  return { source: "{}" };
               });
               // The deadline passes once the describe is running.
               deadline.abort(new QueryTimeoutError("deadline"));
               return (await answer) as never;
            },
         },
      });
      const body = { sqlStatement: "SELECT 1" };
      expect((await request(app).post(SQL_SOURCE_PATH).send(body)).status).toBe(
         504,
      );
      expect(
         (await request(app).post(SQL_SOURCE_PATH).send(body)).status,
         "the first describe is still running in the database, so its slot is held",
      ).toBe(503);
      describe.resolve();
      await new Promise((r) => setTimeout(r, 10));
      expect(
         (await request(app).post(SQL_SOURCE_PATH).send(body)).status,
         "the describe settled, so its slot is back",
      ).toBe(504);
   });

   it("serves both when the cap is disabled, so the 503 above is the gate and not the harness", async () => {
      // limit === 0 makes the middleware a pass-through. If this also returned 503
      // the cases above would prove nothing about admission control.
      installCap("0");
      const gate = deferred<void>();
      const app = compileApp(gate.promise);

      const first = request(app).post(COMPILE_PATH).send({ source: "run: 1" });
      await new Promise((r) => setTimeout(r, 50));
      const second = request(app).post(COMPILE_PATH).send({ source: "run: 1" });
      gate.resolve();

      expect((await first).status).toBe(200);
      expect((await second).status).toBe(200);
   });
});

/**
 * A table's stats read its catalog and, on DuckDB, count its rows: database
 * work, admitted like a query. The slot is taken in the controller, once it
 * knows the connection (a DuckLake catalog read takes none), from the pool
 * the route hands it, so a stats read at the cap is refused like a query.
 */
describe("the stats routes take a slot from the shared pool", () => {
   const paths = [
      "/api/v0/environments/analytics/connections/warehouse/schemas/s/tables/t/stats",
      "/api/v0/projects/analytics/connections/warehouse/schemas/s/tables/t/stats",
   ];
   for (const path of paths) {
      it(`refuses a second concurrent stats read with 503 when the cap is 1: ${path}`, async () => {
         installCap("1");
         const gate = deferred<void>();
         const app = buildRouteApp({
            connectionController: {
               getTableStats: async (...args: unknown[]): Promise<never> => {
                  const options = args[6] as {
                     admit?: () => { release: () => void };
                  };
                  const slot = options.admit?.();
                  try {
                     await gate.promise;
                     return { status: "answered" } as never;
                  } finally {
                     slot?.release();
                  }
               },
            },
         });
         const first = new Promise<number>((resolve, reject) => {
            request(app)
               .get(path)
               .end((err, res) => (err ? reject(err) : resolve(res.status)));
         });
         await new Promise((r) => setTimeout(r, 100));
         const second = await request(app).get(path);
         gate.resolve();
         expect(await first).toBe(200);
         expect(second.status).toBe(503);
      });
   }
});

/**
 * Which routes carry the gate, read from the route table itself: every route
 * that compiles, runs SQL, or runs a query, on both the current and the legacy
 * prefix, and nothing else. The stats routes take theirs in the controller
 * (above), the model query routes theirs in the query use case.
 */
describe("the concurrency gate guards exactly the routes that do database work", () => {
   it("gates every compile and SQL route and no other", () => {
      const gated = registeredRoutes(buildRouteApp())
         .filter((route) => route.gated)
         .map((route) => `${route.method} ${route.path}`)
         .sort();
      const env = "/api/v0/environments/:environmentName";
      const pkg = `${env}/packages/:packageName`;
      const project = "/api/v0/projects/:projectName";
      const projectPkg = `${project}/packages/:packageName`;
      const sql = ["sqlSource", "sqlQuery", "sqlTemporaryTable"];
      expect(gated).toEqual(
         [
            ...sql.flatMap((op) => [
               `POST ${env}/connections/:connectionName/${op}`,
               `POST ${pkg}/connections/:connectionName/${op}`,
               `POST ${project}/connections/:connectionName/${op}`,
               `POST ${projectPkg}/connections/:connectionName/${op}`,
            ]),
            // A proxy's extract describe plans the query on the database
            // (environment connections only, on both prefixes).
            `POST ${env}/connections/:connectionName/extractDescribe`,
            `POST ${project}/connections/:connectionName/extractDescribe`,
            // The report save compiles, then writes under the package lock
            // across a full reload. Its GET twin reads and is ungated.
            `PUT ${pkg}/models/*?`,
            `POST ${pkg}/models/*?/compile`,
            `GET ${project}/connections/:connectionName/queryData`,
            `GET ${projectPkg}/connections/:connectionName/queryData`,
            `POST ${projectPkg}/models/:modelName/compile`,
         ].sort(),
      );
   });

   it("gates the MCP compile tool", () => {
      // The MCP surface takes a slot directly rather than through Express
      // middleware, so the HTTP twin being gated proves nothing about it.
      const source = readFileSync(
         join(import.meta.dir, "mcp/tools/compile_tool.ts"),
         "utf8",
      );
      expect(
         source,
         "compile_tool.ts acquires no query slot, so MCP compile bypasses the cap",
      ).toContain('querySlots.tryAcquire("mcp:compile")');
   });
});

describe("every gated route releases its running count when its handler settles", () => {
   it("wraps the handler of each route behind the slot middleware in QuerySlots.guard", () => {
      const routes = registeredRoutes(buildRouteApp({}));
      const gated = routes.filter((r) => r.gated);
      expect(gated.length).toBeGreaterThan(0);
      expect(
         gated.filter((r) => !r.guarded).map((r) => `${r.method} ${r.path}`),
      ).toEqual([]);
      expect(routes.filter((r) => r.guarded && !r.gated)).toEqual([]);
      // Admission before the handler starts: the slot first, then the guard.
      expect(
         gated
            .filter((r) => !r.slotBeforeGuard)
            .map((r) => `${r.method} ${r.path}`),
      ).toEqual([]);
   });
});
