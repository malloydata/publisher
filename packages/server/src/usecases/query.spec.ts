// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * QueryUseCase runs one sequence for both transports; each documented
 * difference is an option. These cases pin what each option does, over a
 * real compiled model behind a fake store, reading the access record off the
 * logger line it writes.
 */
import {
   afterAll,
   afterEach,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
   spyOn,
} from "bun:test";
import sinon from "sinon";
import {
   AccessDeniedError,
   BadRequestError,
   InvalidQueryRequestError,
   ModelCompilationError,
   ModelNotFoundError,
} from "../errors";
import { logger } from "../logger";
import { QuerySlots } from "../service/query/query_concurrency";
import type { AccessRecord } from "../service/governance/access_record";
import { Model } from "../service/package/model";
import { ModelPolicy } from "../service/model/model_policy";
import { startMetricsHarness } from "../test_helpers/metrics_harness";
import { internalErrorToHttpError } from "../errors";
import { classifyToolError, MCP_MODEL_RESOLUTION } from "../mcp/handler_utils";
import { withSettings } from "../test_helpers/settings_env";
import { resetInstrumentsForTesting } from "../telemetry";
import {
   loadTempPackage,
   type LoadedTempPackage,
} from "../test_helpers/temp_package";
import {
   type QueryCommand,
   type QueryTransportOptions,
   QueryUseCase,
   REST_QUERY_OPTIONS,
} from "./query";
import { fakeOf } from "../test_helpers/store_fakes";
import type { PackageLookup } from "../service/server_root/environment_ports";

let temp: LoadedTempPackage;
let model: Model;

beforeAll(async () => {
   temp = await loadTempPackage({
      "m.malloy":
         "source: s is duckdb.sql('select 1 as a') extend { view: v is { group_by: a } }\n",
   });
   model = temp.pkg.getModel("m.malloy")!;
});

afterAll(async () => {
   await temp.cleanup();
});

let info: ReturnType<typeof spyOn>;
beforeEach(() => {
   info = spyOn(logger, "info").mockImplementation(() => logger);
});
afterEach(() => {
   info.mockRestore();
   sinon.restore();
});

function records(): AccessRecord[] {
   return (info.mock.calls as unknown[][])
      .filter(([message]) => message === "Access record")
      .map(([, record]) => record as AccessRecord);
}

/** The pool every use case in this file takes its slot from. */
const slots = new QuerySlots();
const getActiveQueryCount = () => slots.active;

function useCaseOver(
   version?: string,
   refusedReloads: Map<
      string,
      { message: string; failedAt: string }
   > = new Map(),
) {
   const pkg = {
      getModel: (path: string) => (path === "m.malloy" ? model : undefined),
      getDeclaredQueryMetadata: () => null,
      getVersionId: () => version,
   };
   const environment = {
      assertCanAdmitQuery: () => {},
      getRefusedReloads: () => refusedReloads,
      getPackage: async () => pkg,
      getApiConnection: () => {
         throw new Error("no such connection");
      },
   };
   const store = fakeOf<PackageLookup>({
      getEnvironment: async () => environment,
   });
   return new QueryUseCase(store, slots);
}

const COMMAND: QueryCommand = {
   environmentName: "env",
   packageName: "pkg",
   modelPath: "m.malloy",
   sourceName: "s",
   queryName: "v",
   identity: {},
};

const REST: QueryTransportOptions = { ...REST_QUERY_OPTIONS, shape: "full" };

/** What Model.runQuery was called with. */
function spyRun() {
   const spy = sinon.spy(model, "runQuery");
   return () => {
      const [, request, privileges] = spy.firstCall.args;
      return {
         sourceName: request.sourceName,
         queryName: request.queryName,
         query: request.query,
         metadata: request.queryMetadataInput as
            | { version?: string }
            | undefined,
         shape: request.responseShape,
         bypassAuthorize: privileges?.bypassAuthorize ?? false,
      };
   };
}

describe("QueryUseCase", () => {
   it("runs the query, records it, and hands the outcome to present", async () => {
      const args = spyRun();
      const out = await useCaseOver("1.0.0").run(COMMAND, REST, (o) => o);
      expect(out.version).toBe("1.0.0");
      expect(out.result.serializedResult).toContain('"a"');
      expect(args()).toMatchObject({
         sourceName: "s",
         queryName: "v",
         shape: "full",
         metadata: { version: "1.0.0" },
      });
      expect(records()).toHaveLength(1);
      expect(records()[0]).toMatchObject({
         outcome: "ok",
         version: "1.0.0",
         requestedSource: "s",
         adHoc: false,
      });
   });

   it("refuses a missing model with the transport's wording, after recording the version", async () => {
      const err = await useCaseOver("2.0.0")
         .run({ ...COMMAND, modelPath: "nope.malloy" }, REST, (o) => o)
         .catch((e: unknown) => e);
      expect(err).toBeInstanceOf(ModelNotFoundError);
      expect((err as Error).message).toBe('No queryable model "nope.malloy".');
      expect(records()[0]).toMatchObject({ status: 404, version: "2.0.0" });
   });

   it("refuseNotebook refuses a missing model while resolving, before the version is recorded", async () => {
      const onSetupError = sinon.spy();
      const err = await useCaseOver("2.0.0")
         .run(
            { ...COMMAND, modelPath: "nope.malloy" },
            {
               ...REST,
               refuseNotebook: true,
               modelNotFound: () => new ModelNotFoundError("early"),
               onSetupError,
            },
            (o) => o,
         )
         .catch((e: unknown) => e);
      expect((err as Error).message).toBe("early");
      expect(records()[0]).toMatchObject({ status: 404 });
      expect(records()[0].version).toBeUndefined();
      // The transport's own refusal is not a setup error.
      expect(onSetupError.called).toBe(false);
   });

   it("eagerCompile reports a compile failure to onSetupError and rethrows it", async () => {
      const broken = new Error("does not compile");
      sinon.stub(model, "getCompilationError").returns(broken);
      const onSetupError = sinon.spy();
      const err = await useCaseOver("2.0.0")
         .run(COMMAND, { ...REST, eagerCompile: true, onSetupError }, (o) => o)
         .catch((e: unknown) => e);
      expect(err).toBe(broken);
      expect(onSetupError.calledOnceWith(broken)).toBe(true);
      expect(records()[0].version).toBeUndefined();
   });

   it("eagerCompile surfaces a placeholder's compile error exactly as getModel() throws it", async () => {
      const failure = new ModelCompilationError({
         message: "Error(s) compiling model:\nline 1: 'nope' is not defined",
      });
      // On the package's surface (it has none): a file off it answers the
      // query route's 404 instead (below).
      const placeholder = Model.fromCompilationError(
         "pkg",
         "m.malloy",
         "model",
         failure,
         { policy: ModelPolicy.fixed({}) },
      );
      const thrownByGetModel = await placeholder
         .getModel()
         .catch((e: unknown) => e);
      const resolved = await new QueryUseCase(
         fakeOf<PackageLookup>({
            getEnvironment: async () =>
               ({
                  assertCanAdmitQuery: () => {},
                  getPackage: async () => ({
                     getModel: () => placeholder,
                  }),
               }) as never,
         }),
         slots,
      )
         .run(COMMAND, { ...REST, eagerCompile: true }, (o) => o)
         .catch((e: unknown) => e);
      // The same object, so the same class, status and message reach the
      // transport.
      expect(resolved).toBe(thrownByGetModel);
      expect(resolved).toBeInstanceOf(ModelCompilationError);
      expect((resolved as Error).message).toBe(failure.message);
   });

   describe("a file that does not compile, off the package's surface", () => {
      const failure = () =>
         new ModelCompilationError({
            message: "Error(s) compiling model:\nline 1: 'nope' is not defined",
         });
      /** A placeholder for `h.malloy`, on the surface or off it. */
      const broken = (onSurface: boolean) =>
         Model.fromCompilationError("pkg", "h.malloy", "model", failure(), {
            policy: ModelPolicy.fixed({
               queryBoundary: {
                  mode: "declared",
                  exploresDeclared: true,
                  isQueryEntryPoint: onSurface,
               },
            }),
         });
      const useCaseOn = (served: Model) =>
         new QueryUseCase(
            fakeOf<PackageLookup>({
               getEnvironment: async () =>
                  ({
                     assertCanAdmitQuery: () => {},
                     getPackage: async () => ({
                        getModel: (path: string) =>
                           path === "h.malloy" ? served : undefined,
                        getDeclaredQueryMetadata: () => null,
                        getVersionId: () => undefined,
                     }),
                     getApiConnection: () => {
                        throw new Error("no such connection");
                     },
                  }) as never,
            }),
            slots,
         );
      const MCP: QueryTransportOptions = {
         ...REST,
         ...MCP_MODEL_RESOLUTION,
         shape: "compact",
      };
      const HIDDEN = 'No queryable model "h.malloy".';
      const answer = async (
         served: Model,
         options: QueryTransportOptions,
         includeHiddenFilesAndSources = false,
      ) => {
         const error = (await useCaseOn(served)
            .run(
               {
                  ...COMMAND,
                  modelPath: "h.malloy",
                  ...(includeHiddenFilesAndSources
                     ? { includeHiddenFilesAndSources }
                     : {}),
               },
               options,
               (o) => o,
            )
            .then(
               () => undefined,
               (e: unknown) => e,
            )) as Error;
         return {
            rest: internalErrorToHttpError(error, { log: false }),
            mcp: classifyToolError("executeQuery", "env/pkg", error).message,
         };
      };

      for (const [transport, options] of [
         ["REST", REST],
         ["MCP", MCP],
      ] as const) {
         it(`${transport}: answers the hidden file's 404, word for word, never its compile error`, async () => {
            const hiddenModel = broken(false);
            const hidden = await answer(hiddenModel, options);
            expect(hidden.rest.status).toBe(404);
            expect(hidden.rest.json.message).toBe(HIDDEN);
            expect(hidden.mcp).not.toContain("nope");
            // Exactly what a query that compiles is refused with: the
            // surface check the query route runs on every hidden file.
            const wellFormed = (() => {
               try {
                  hiddenModel.assertFileOnSurface();
               } catch (e) {
                  return e as Error;
               }
               throw new Error("h.malloy is on the surface");
            })();
            expect(hidden).toEqual({
               rest: internalErrorToHttpError(wellFormed, { log: false }),
               mcp: classifyToolError("executeQuery", "env/pkg", wellFormed)
                  .message,
            });
         });

         it(`${transport}: a file on the surface still answers its compile error`, async () => {
            const visible = await answer(broken(true), options);
            expect(visible.rest.status).toBe(424);
            expect(visible.rest.json.message).toContain(
               "'nope' is not defined",
            );
            expect(visible.mcp).toContain("'nope' is not defined");
         });

         it(`${transport}: a caller who sees hidden files gets the hidden file's compile error`, async () => {
            const shown = await answer(broken(false), options, true);
            expect(shown.rest.status).toBe(424);
            expect(shown.rest.json.message).toContain("'nope' is not defined");
         });
      }
   });

   it("eagerCompile does not build the compiled model of a model that compiled", async () => {
      const getModel = sinon.spy(model, "getModel");
      await useCaseOver()
         .run(COMMAND, { ...REST, eagerCompile: true }, (o) => o)
         .catch(() => undefined);
      expect(getModel.called).toBe(false);
   });

   it("refuses malformed query metadata as a 400", async () => {
      const err = await useCaseOver()
         .run({ ...COMMAND, queryClass: "nonsense" }, REST, (o) => o)
         .catch((e: unknown) => e);
      expect(err).toBeInstanceOf(BadRequestError);
   });

   // A watched package whose save failed to compile keeps serving its last
   // model, gate included; a refusal from that gate says so, never the error.
   it("a 403 from a package whose last reload failed says so, and where to read why", async () => {
      sinon
         .stub(model, "runQuery")
         .rejects(AccessDeniedError.forSource("s", "lock"));
      const refused = new Map([
         [
            "pkg",
            {
               message: "the gate's own text",
               failedAt: "2026-12-09T19:00:00.000Z",
            },
         ],
      ]);
      const err = await useCaseOver(undefined, refused)
         .run(COMMAND, REST, (o) => o)
         .catch((e: unknown) => e);
      expect(err).toBeInstanceOf(AccessDeniedError);
      expect((err as Error).message).toBe(
         'Access denied for source "s". Package "pkg" is answering from the model it compiled before its last reload, which failed at 2026-12-09T19:00:00.000Z, so the access rules in force may not be the ones in its files. GET /api/v0/status (or get_status) lists that reload\'s error under loadErrors; fix the model and reload.',
      );
      expect(records()[0]).toMatchObject({ status: 403 });
   });

   it("a 403 is unchanged when the reload did not fail, or a published version answered", async () => {
      sinon
         .stub(model, "runQuery")
         .rejects(AccessDeniedError.forSource("s", "lock"));
      const refused = new Map([
         ["pkg", { message: "x", failedAt: "2026-12-09T19:00:00.000Z" }],
      ]);
      for (const useCase of [useCaseOver(), useCaseOver("1.0.0", refused)]) {
         const err = await useCase
            .run(COMMAND, REST, (o) => o)
            .catch((e: unknown) => e);
         expect((err as Error).message).toBe('Access denied for source "s".');
      }
   });

   it("honors the bypass only when the transport does", async () => {
      const honored = spyRun();
      await useCaseOver().run(
         { ...COMMAND, bypassAuthorize: true },
         REST,
         (o) => o,
      );
      expect(honored().bypassAuthorize).toBe(true);
      sinon.restore();
      const ignored = spyRun();
      await useCaseOver().run(
         { ...COMMAND, bypassAuthorize: true },
         { ...REST, honorBypassAuthorize: false },
         (o) => o,
      );
      expect(ignored().bypassAuthorize).toBe(false);
   });

   it("refuses ad-hoc text sent with a sourceName as a 400 naming it", async () => {
      const err = await useCaseOver()
         .run(
            { ...COMMAND, queryName: undefined, query: "run: s -> v" },
            REST,
            (o) => o,
         )
         .catch((e: unknown) => e);
      expect(err).toBeInstanceOf(InvalidQueryRequestError);
      expect((err as Error).message).toContain(
         "`sourceName` cannot be sent with `query`",
      );
      // Refused as malformed, so not recorded as an ad-hoc request.
      expect(records()[0]).toMatchObject({
         status: 400,
         requestedSource: "s",
         adHoc: false,
      });
   });

   it("counts a request refused for its shape once, as rejected, under its model's labels", async () => {
      const metrics = await startMetricsHarness();
      resetInstrumentsForTesting();
      try {
         await useCaseOver()
            .run(
               { ...COMMAND, queryName: undefined, query: "run: s -> v" },
               REST,
               (o) => o,
            )
            .catch(() => undefined);
         const recorded = await metrics.collectAttributes(
            "malloy_model_query_duration",
         );
         // One sample, not merely one label set.
         expect(
            (await metrics.collectHistogram("malloy_model_query_duration"))
               .count,
         ).toBe(1);
         expect(recorded).toEqual([
            {
               "malloy.model.path": "m.malloy",
               "malloy.package": "pkg",
               "malloy.model.query.status": "rejected",
               "malloy.environment": "env",
            },
         ]);
      } finally {
         await metrics.shutdown();
         resetInstrumentsForTesting();
      }
   });

   it("records no sample for a malformed request to a model or package that does not resolve", async () => {
      const metrics = await startMetricsHarness();
      resetInstrumentsForTesting();
      try {
         // Malformed (`query` beside a view's names), and sent to a made-up
         // model in a served package, then to a made-up package.
         const malformed = { ...COMMAND, query: "run: s -> v" };
         await useCaseOver()
            .run({ ...malformed, modelPath: "made-up.malloy" }, REST, (o) => o)
            .catch(() => undefined);
         const nowhere = fakeOf<PackageLookup>({
            getEnvironment: async () => {
               throw new Error("no package");
            },
         });
         await new QueryUseCase(nowhere, slots)
            .run({ ...malformed, packageName: "made-up" }, REST, (o) => o)
            .catch(() => undefined);
         expect(
            await metrics.collectAttributes("malloy_model_query_duration"),
         ).toEqual([]);
      } finally {
         await metrics.shutdown();
         resetInstrumentsForTesting();
      }
   });

   it("refuses ad-hoc text sent with a queryName, and a request naming nothing to run", async () => {
      for (const command of [
         { ...COMMAND, sourceName: undefined, query: "run: s -> v" },
         { ...COMMAND, query: "run: s -> v" },
         { ...COMMAND, queryName: undefined },
         { ...COMMAND, sourceName: undefined, queryName: undefined },
      ]) {
         const err = await useCaseOver()
            .run(command, REST, (o) => o)
            .catch((e: unknown) => e);
         expect(err).toBeInstanceOf(InvalidQueryRequestError);
      }
   });

   it("runs ad-hoc text, stamping the answering version", async () => {
      const args = spyRun();
      await useCaseOver("1.0.0").run(
         {
            ...COMMAND,
            sourceName: undefined,
            queryName: undefined,
            query: "run: s -> { group_by: a }",
         },
         { ...REST, shape: "compact" },
         (o) => o,
      );
      const seen = args();
      expect(seen.query).toBe("run: s -> { group_by: a }");
      expect(seen.shape).toBe("compact");
      expect(seen.metadata?.version).toBe("1.0.0");
      expect(records()[0]).toMatchObject({ adHoc: true });
   });

   it("takes the slot only when given a label, and holds it through present", async () => {
      await withSettings(
         { env: { PUBLISHER_MAX_CONCURRENT_QUERIES: "4" } },
         async () => {
            const before = getActiveQueryCount();
            const heldWithout = await useCaseOver().run(COMMAND, REST, () =>
               getActiveQueryCount(),
            );
            expect(heldWithout).toBe(before);
            const heldWith = await useCaseOver().run(
               COMMAND,
               { ...REST, querySlotLabel: "spec" },
               () => getActiveQueryCount(),
            );
            expect(heldWith).toBe(before + 1);
            expect(getActiveQueryCount()).toBe(before);
         },
      );
   });

   it("records a failure to present as the request's outcome and releases the slot", async () => {
      await withSettings(
         { env: { PUBLISHER_MAX_CONCURRENT_QUERIES: "4" } },
         async () => {
            const before = getActiveQueryCount();
            const err = await useCaseOver()
               .run(COMMAND, { ...REST, querySlotLabel: "spec" }, () => {
                  throw new Error("cannot shape");
               })
               .catch((e: unknown) => e);
            expect((err as Error).message).toBe("cannot shape");
            expect(getActiveQueryCount()).toBe(before);
            expect(records()[0]).toMatchObject({ status: 500 });
         },
      );
   });

   it("records a refusal made before run", async () => {
      await useCaseOver().recordRefusal(
         COMMAND,
         new BadRequestError("bad param"),
      );
      expect(records()[0]).toMatchObject({
         status: 400,
         environment: "env",
         adHoc: false,
      });
   });
});
