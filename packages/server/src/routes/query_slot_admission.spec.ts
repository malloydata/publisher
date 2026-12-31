// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The REST model query routes take their query slot once the model resolves,
 * as MCP's execute_query does: inside the access record, after the request is
 * validated and its environment, package and model are found, and before the
 * query runs. So, at the concurrency cap:
 *
 * - a request that is malformed, or whose environment, package or model does
 *   not resolve, answers that refusal (400, 404), never the cap's 503;
 * - a request whose model resolves is refused 503 `ADMISSION_REFUSED`, and its
 *   access record carries the version that would have answered;
 * - memory back-pressure still refuses first, before anything is looked up.
 *
 * The slot is held only while the query runs: none while the model resolves
 * (a cold package load), and the pool never admits more than the cap however
 * many requests arrive at once. Driven through the real route table, the real
 * QueryController and QueryUseCase, over a store double.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import request from "supertest";

import { QueryController } from "../controller/query.controller";
import {
   AdmissionRefusedError,
   BadRequestError,
   EnvironmentNotFoundError,
   modelNotQueryableMessage,
   NotQueryableError,
   PackageNotFoundError,
} from "../errors";
import { logger } from "../logger";
import { registerExecuteQueryTool } from "../mcp/tools/execute_query_tool";
import { QuerySlots } from "../service/query/query_concurrency";
import type { AccessRecord } from "../service/governance/access_record";
import type {
   McpExposureReader,
   PackageLookup,
} from "../service/server_root/environment_ports";
import type { QueryRequest } from "../service/query/model_query_request";
import { buildRouteApp } from "../test_helpers/route_app";
import { installSettings } from "../test_helpers/settings_env";
import { fakeOf } from "../test_helpers/store_fakes";
import { QueryUseCase } from "../usecases/query";

const ROUTES = [
   ["the environments route", "/api/v0/environments"],
   ["the legacy projects route", "/api/v0/projects"],
] as const;

const queryPath = (
   prefix: string,
   env = "env",
   pkg = "pkg",
   model = "m.malloy",
) => `${prefix}/${env}/packages/${pkg}/models/${model}/query`;

const BODY = { query: "run: s -> { aggregate: n is count() }" };

let restoreSettings: (() => void) | undefined;
function installCap(cap: number): void {
   restoreSettings?.();
   restoreSettings = installSettings({
      env: { PUBLISHER_MAX_CONCURRENT_QUERIES: String(cap) },
   }).restore;
}

let info: ReturnType<typeof spyOn>;
let quiet: ReturnType<typeof spyOn>[] = [];
beforeEach(() => {
   info = spyOn(logger, "info").mockImplementation(() => logger);
   quiet = [
      spyOn(logger, "warn").mockImplementation(() => logger),
      spyOn(logger, "error").mockImplementation(() => logger),
   ];
});
afterEach(() => {
   info.mockRestore();
   for (const spy of quiet) spy.mockRestore();
   restoreSettings?.();
   restoreSettings = undefined;
});

function records(): AccessRecord[] {
   return (info.mock.calls as unknown[][])
      .filter(([message]) => message === "Access record")
      .map(([, record]) => record as AccessRecord);
}

/** A promise plus the handle that settles it. */
function deferred(): { promise: Promise<void>; resolve: () => void } {
   let resolve!: () => void;
   const promise = new Promise<void>((r) => (resolve = r));
   return { promise, resolve };
}

/** Polls until `predicate` holds, or gives up after `ms`. */
async function until(predicate: () => boolean, ms = 2000): Promise<boolean> {
   const deadline = Date.now() + ms;
   while (!predicate() && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 5));
   }
   return predicate();
}

/**
 * A model whose query waits for `gate`, then fails with a 400 the test can
 * tell from a refusal at the cap. `running` counts queries inside it.
 */
function gatedModel(gate: Promise<void>) {
   const model = {
      running: 0,
      peak: 0,
      carriesReportTag: () => false,
      assertFileOnSurface: () => {},
      runQuery: async (_audit: unknown, _request: QueryRequest) => {
         model.running += 1;
         model.peak = Math.max(model.peak, model.running);
         try {
            await gate;
         } finally {
            model.running -= 1;
         }
         throw new BadRequestError("the query ran");
      },
   };
   return model;
}

interface StoreOptions {
   /** Settles before the package lookup answers: a cold package load. */
   loading?: Promise<void>;
   /** Called once the package lookup has answered. */
   onResolved?: () => void;
   backpressured?: boolean;
   version?: string;
}

/** A store serving environment `env`, package `pkg` and, if given, model `m.malloy`. */
function storeOf(model: unknown, options: StoreOptions = {}) {
   const pkg = {
      getModel: (path: string) =>
         path === "m.malloy" && model ? model : undefined,
      getDeclaredQueryMetadata: () => null,
      getVersionId: () => options.version,
   };
   const environment = {
      assertCanAdmitQuery: () => {
         if (options.backpressured) {
            throw new AdmissionRefusedError("memory back-pressure");
         }
      },
      getPackage: async (name: string) => {
         await options.loading;
         if (name !== "pkg") throw new PackageNotFoundError(`no ${name}`);
         options.onResolved?.();
         return pkg;
      },
      getApiConnection: () => {
         throw new Error("no such connection");
      },
   };
   return fakeOf<PackageLookup & McpExposureReader>({
      getEnvironment: async (name: string) => {
         if (name !== "env") throw new EnvironmentNotFoundError(`no ${name}`);
         return environment;
      },
      mcpIncludeHiddenFilesAndSources: false,
   } as never);
}

function appOver(store: PackageLookup & McpExposureReader, slots: QuerySlots) {
   return buildRouteApp({
      environmentStore: store,
      queryController: new QueryController(new QueryUseCase(store, slots)),
      querySlots: slots,
   });
}

describe("at the concurrency cap, a request whose model does not resolve answers that refusal", () => {
   for (const [name, prefix] of ROUTES) {
      it(`on ${name}`, async () => {
         installCap(1);
         const slots = new QuerySlots();
         const app = appOver(storeOf(null), slots);
         const held = slots.tryAcquire("spec");
         try {
            const cases: [string, string, Record<string, unknown>, number][] = [
               [
                  "a malformed body",
                  queryPath(prefix),
                  { ...BODY, timeoutMs: "soon" },
                  400,
               ],
               ["an unknown environment", queryPath(prefix, "nope"), BODY, 404],
               [
                  "an unknown package",
                  queryPath(prefix, "env", "nope"),
                  BODY,
                  404,
               ],
               ["a missing model", queryPath(prefix), BODY, 404],
            ];
            const answers = [];
            for (const [label, path, body] of cases) {
               const res = await request(app).post(path).send(body);
               answers.push([label, res.status]);
            }
            expect(answers).toEqual(
               cases.map(([label, , , status]) => [label, status]),
            );
            // The one slot is still the one held above: none was taken.
            expect(slots.active).toBe(1);
         } finally {
            held.release();
         }
      });
   }
});

describe("at the concurrency cap, a request whose model resolves is refused 503", () => {
   for (const [name, prefix] of ROUTES) {
      it(`on ${name}, recorded with the version that would have answered`, async () => {
         installCap(1);
         const slots = new QuerySlots();
         const app = appOver(
            storeOf(gatedModel(Promise.resolve()), { version: "1.2.0" }),
            slots,
         );
         const held = slots.tryAcquire("spec");
         try {
            const res = await request(app)
               .post(queryPath(prefix))
               .set("x-publisher-caller", "alice@example.com")
               .send({ queryName: "by_area" });
            expect(res.status).toBe(503);
            expect(res.body.reason).toBe("ADMISSION_REFUSED");
            expect(res.headers["retry-after"]).toBeDefined();
         } finally {
            held.release();
         }
         expect(records()).toMatchObject([
            {
               outcome: "error",
               status: 503,
               modelPath: "m.malloy",
               queryName: "by_area",
               version: "1.2.0",
               caller: "alice@example.com",
            },
         ]);
      });
   }
});

describe("at the concurrency cap, a file off the surface answers as a missing one", () => {
   for (const [name, prefix] of ROUTES) {
      it(`on ${name}, byte for byte, with no slot taken`, async () => {
         installCap(1);
         const slots = new QuerySlots();
         // What Model.assertFileOnSurface throws for a hidden file in a gated
         // package: the same words a missing model answers with.
         const hidden = {
            ...gatedModel(Promise.resolve()),
            assertFileOnSurface: () => {
               throw new NotQueryableError(
                  modelNotQueryableMessage("m.malloy"),
               );
            },
         };
         const held = slots.tryAcquire("spec");
         try {
            const answer = async (model: unknown) => {
               const res = await request(appOver(storeOf(model), slots))
                  .post(queryPath(prefix))
                  .send(BODY);
               return { status: res.status, body: res.body };
            };
            const missing = await answer(null);
            expect(missing.status).toBe(404);
            expect(await answer(hidden)).toEqual(missing);
            expect(slots.active).toBe(1);
         } finally {
            held.release();
         }
      });
   }
});

describe("memory back-pressure still refuses before anything is looked up", () => {
   for (const [name, prefix] of ROUTES) {
      it(`on ${name}, a missing model included`, async () => {
         const slots = new QuerySlots();
         const app = appOver(storeOf(null, { backpressured: true }), slots);
         const res = await request(app).post(queryPath(prefix)).send(BODY);
         expect(res.status).toBe(503);
         expect(res.body.reason).toBe("ADMISSION_REFUSED");
      });
   }
});

describe("the slot is held only while the query runs", () => {
   for (const [name, prefix] of ROUTES) {
      it(`on ${name}: none while the model resolves, taken without waiting once it has`, async () => {
         installCap(4);
         const slots = new QuerySlots();
         const loading = deferred();
         const gate = deferred();
         const model = gatedModel(gate.promise);
         const order: string[] = [];
         const tryAcquire = slots.tryAcquire.bind(slots);
         spyOn(slots, "tryAcquire").mockImplementation((label: string) => {
            order.push("slot");
            const handle = tryAcquire(label);
            // Try-or-refuse: a handle, never a promise to wait on.
            expect(handle).not.toBeInstanceOf(Promise);
            return handle;
         });
         const app = appOver(
            storeOf(model, {
               loading: loading.promise,
               onResolved: () => order.push("resolved"),
            }),
            slots,
         );
         const answered = request(app).post(queryPath(prefix)).send(BODY);
         const done = answered.then((res) => res.status);
         // Parked in the package lookup: no slot held, nothing running.
         await new Promise((r) => setTimeout(r, 50));
         expect(order).toEqual([]);
         expect(slots.active).toBe(0);
         expect(slots.running).toBe(0);

         loading.resolve();
         expect(await until(() => model.running === 1)).toBe(true);
         expect(order).toEqual(["resolved", "slot"]);
         expect(slots.active).toBe(1);
         expect(slots.running).toBe(1);

         gate.resolve();
         expect(await done).toBe(400);
         expect(slots.active).toBe(0);
         expect(slots.running).toBe(0);
      });
   }
});

describe("under load, the pool admits exactly the cap", () => {
   it("runs the cap's worth, refuses the rest 503, answers unresolvable ones 404, and drains to zero", async () => {
      const CAP = 3;
      installCap(CAP);
      const slots = new QuerySlots();
      const gate = deferred();
      const model = gatedModel(gate.promise);
      const app = appOver(storeOf(model), slots);
      const statuses: number[] = [];
      const send = (path: string) =>
         request(app)
            .post(path)
            .send(BODY)
            .then((res) => {
               statuses.push(res.status);
               return res.status;
            });

      const resolvable = Array.from({ length: 10 }, (_, i) =>
         send(queryPath(ROUTES[i % 2][1])),
      );
      const unresolvable = Array.from({ length: 6 }, (_, i) =>
         send(queryPath(ROUTES[i % 2][1], "env", "pkg", "missing.malloy")),
      );
      await Promise.all(unresolvable);
      // Every refusal has answered while the admitted queries still run.
      expect(await until(() => statuses.length === 6 + 10 - CAP)).toBe(true);
      expect(model.running).toBe(CAP);
      expect(slots.active).toBe(CAP);

      gate.resolve();
      const answered = await Promise.all(resolvable);
      expect(answered.filter((s) => s === 400)).toHaveLength(CAP);
      expect(answered.filter((s) => s === 503)).toHaveLength(10 - CAP);
      expect(statuses.filter((s) => s === 404)).toHaveLength(6);
      expect(model.peak).toBe(CAP);
      expect(slots.active).toBe(0);
      expect(slots.running).toBe(0);
   });
});

/**
 * A driver call that never settles, whatever its abort signal says (db-mysql
 * and db-trino read none; a dead connection answers nothing): the query use
 * case lets its slot and running count go at twice the query's own timeout
 * (the request's `timeoutMs`, else query.timeoutMs), with the warning a held
 * request slot logs, and never when timeouts are off.
 */
describe("a query whose driver call never settles gives its slot back at the bound", () => {
   const NEVER = {
      // What MCP's eager compile reads: a model that compiled.
      getType: () => "model",
      isFileOnSurface: () => true,
      assertFileOnSurface: () => {},
      getCompilationError: () => undefined,
      carriesReportTag: () => false,
      runQuery: () => new Promise<never>(() => undefined),
   };

   function installBound(timeoutMs = "50"): void {
      restoreSettings?.();
      // The bound is twice the query's timeout: 100 ms at the server's 50.
      restoreSettings = installSettings({
         env: {
            PUBLISHER_MAX_CONCURRENT_QUERIES: "2",
            PUBLISHER_QUERY_TIMEOUT_MS: timeoutMs,
            PUBLISHER_QUERY_MAX_TIMEOUT_MS: "1000",
         },
      }).restore;
   }

   function letGoWarnings(): unknown[][] {
      return (quiet[0].mock.calls as unknown[][]).filter(
         ([message]) =>
            typeof message === "string" &&
            message.startsWith("Releasing a query slot"),
      );
   }

   for (const [name, prefix] of ROUTES) {
      it(`on ${name}`, async () => {
         installBound();
         const slots = new QuerySlots();
         const app = appOver(storeOf(NEVER), slots);
         // Never answered: the query never settles.
         request(app)
            .post(queryPath(prefix))
            .send(BODY)
            .end(() => undefined);
         expect(await until(() => slots.active === 1)).toBe(true);
         expect(slots.running).toBe(1);
         expect(await until(() => slots.active === 0, 3000)).toBe(true);
         expect(slots.running).toBe(0);
         expect(letGoWarnings()).toMatchObject([
            [expect.any(String), { boundMs: 100, route: expect.any(String) }],
         ]);
      });
   }

   it("at twice the request's own timeout, not the server's, when it asked for a longer one", async () => {
      installBound();
      const slots = new QuerySlots();
      const app = appOver(storeOf(NEVER), slots);
      request(app)
         .post(queryPath("/api/v0/environments"))
         .send({ ...BODY, timeoutMs: 300 })
         .end(() => undefined);
      expect(await until(() => slots.active === 1)).toBe(true);
      // Well past twice the server's 50 ms, inside twice the request's 300.
      await new Promise((r) => setTimeout(r, 300));
      expect(slots.active, "the query is inside its own timeout").toBe(1);
      expect(letGoWarnings()).toEqual([]);
      expect(await until(() => slots.active === 0, 3000)).toBe(true);
      expect(letGoWarnings()).toMatchObject([
         [expect.any(String), { boundMs: 600 }],
      ]);
   });

   it("never, when query timeouts are off", async () => {
      installBound("0");
      const slots = new QuerySlots();
      const app = appOver(storeOf(NEVER), slots);
      // Any long timer set for the query would be a backstop under another
      // bound (a fallback to the default timeout, say).
      const timers = spyOn(globalThis, "setTimeout");
      request(app)
         .post(queryPath("/api/v0/environments"))
         .send(BODY)
         .end(() => undefined);
      expect(await until(() => slots.active === 1)).toBe(true);
      const longTimers = timers.mock.calls.filter(
         ([, ms]) => typeof ms === "number" && ms >= 60_000,
      );
      timers.mockRestore();
      expect(longTimers).toEqual([]);
      // Past the old fallback's scale for this test: nothing lets it go.
      await new Promise((r) => setTimeout(r, 400));
      expect(slots.active, "a query with no timeout may run on").toBe(1);
      expect(slots.running).toBe(1);
      expect(letGoWarnings()).toEqual([]);
   });

   it("on MCP execute_query", async () => {
      installBound();
      const slots = new QuerySlots();
      const store = storeOf(NEVER);
      let handler:
         | ((params: Record<string, unknown>) => Promise<unknown>)
         | undefined;
      registerExecuteQueryTool(
         {
            registerTool: (_n: string, _s: unknown, h: typeof handler) => {
               handler = h;
            },
         } as never,
         store,
         new QueryUseCase(store, slots),
      );
      void handler!({
         environmentName: "env",
         packageName: "pkg",
         modelPath: "m.malloy",
         query: BODY.query,
      }).catch(() => undefined);
      expect(await until(() => slots.active === 1)).toBe(true);
      expect(await until(() => slots.active === 0, 3000)).toBe(true);
      expect(slots.running).toBe(0);
      expect(letGoWarnings()).toMatchObject([
         [expect.any(String), { boundMs: 100, route: "mcp:executeQuery" }],
      ]);
   });
});
