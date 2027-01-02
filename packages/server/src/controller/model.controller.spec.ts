// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it } from "bun:test";
import sinon from "sinon";

import { MalloyError } from "@malloydata/malloy";
import request from "supertest";
import {
   EnvironmentNotFoundError,
   ModelCompilationError,
   BuildPlanRefreshingError,
   ModelNotFoundError,
   NotQueryableError,
   PackageNotFoundError,
} from "../errors";
import { API_PREFIX, buildRouteApp } from "../test_helpers/route_app";
import type { EnvironmentStore } from "../service/server_root/environment_store";
import { ModelController } from "./model.controller";
import { fakeOf } from "../test_helpers/store_fakes";
import type { PackageLookup } from "../service/server_root/environment_ports";

/**
 * `getModel` returns the compiled model AND the file's own Malloy text, so a
 * client can show the code beside the compiled view of the same file with one
 * request. The store, environment, package, and model are sinon fakes: this is
 * about the controller's shaping of the response, not compilation.
 */
const SOURCE_TEXT = 'source: flights is duckdb.table("flights.parquet")\n';

function buildController(
   model: {
      getType: () => "model" | "notebook";
      getModel?: sinon.SinonStub;
      assertFileOnSurface?: () => void;
      showsFileText?: (text: string) => boolean;
      lockOutcome?: (
         name: string,
         givens: Readonly<Record<string, unknown>>,
      ) => Promise<"admit" | "deny" | "unresolvable">;
   },
   getModelFileText: sinon.SinonStub = sinon.stub().resolves(SOURCE_TEXT),
   plan: { getBuildPlan?: () => unknown } = {},
   imports: string[] = [],
) {
   // The text is read from the PACKAGE on getPackage's lock-free fast path,
   // never through the environment's locked read — the fake environment
   // deliberately has no getModelFileText.
   const fakePackage = {
      getModel: sinon.stub().returns({
         assertFileOnSurface: () => {},
         showsFileText: () => true,
         getModelDef: () => undefined,
         // A model with nothing in it: no entry built over another.
         servedModelDefText: () => '{"contents":{}}',
         joinTargets: () => new Set(),
         publishedSourceIds: () => new Set(),
         annotationFacts: () => ({
            indexed: new Map(),
            declarationOf: () => undefined,
         }),
         ...model,
      }),
      getModelFileText,
      hiddenSources: async () => new Set(),
      importedModelPaths: () => imports,
      isBuildPlanUnavailable: () => plan.getBuildPlan === undefined,
      ...plan,
   };
   const fakeEnv = { getPackage: sinon.stub().resolves(fakePackage) };
   const fakeStore = fakeOf<PackageLookup>({
      getEnvironment: sinon.stub().resolves(fakeEnv),
   });
   return { controller: new ModelController(fakeStore), getModelFileText };
}

const COMPILED = { modelPath: "flights.malloy", sourceInfos: ["{}"] };

describe("ModelController.getModel", () => {
   afterEach(() => sinon.restore());

   it("omits the sources a caller cannot enter when givens are supplied", async () => {
      const compiled = {
         modelPath: "clinic.malloy",
         sources: [
            { name: "open_src", givens: [] },
            {
               name: "chart",
               givens: [{ name: "ROLES", type: "string[]", secure: true }],
               authorize: ["'clinician' in $ROLES"],
            },
         ],
         queries: [
            { name: "q_open", sourceName: "open_src" },
            { name: "q_chart", sourceName: "chart" },
         ],
         sourceInfos: ['{"name":"open_src"}', '{"name":"chart"}'],
      };
      const { controller } = buildController({
         getType: () => "model",
         getModel: sinon.stub().resolves(compiled),
         // `chart`'s lock, as the query route's evaluator decides it.
         lockOutcome: async (
            name: string,
            givens: Readonly<Record<string, unknown>>,
         ) =>
            name !== "chart" ||
            (Array.isArray(givens.ROLES) && givens.ROLES.includes("clinician"))
               ? "admit"
               : "deny",
      });
      const asBilling = await controller.getModel(
         "env",
         "faa",
         "clinic.malloy",
         { givens: { ROLES: ["billing"] } },
      );
      expect(asBilling.sources?.map((s) => s.name)).toEqual(["open_src"]);
      expect(asBilling.queries?.map((q) => q.name)).toEqual(["q_open"]);
      expect(asBilling.sourceInfos).toEqual(['{"name":"open_src"}']);
      const asClinician = await controller.getModel(
         "env",
         "faa",
         "clinic.malloy",
         { givens: { ROLES: ["clinician"] } },
      );
      expect(asClinician.sources?.map((s) => s.name)).toEqual([
         "open_src",
         "chart",
      ]);
      const noGivens = await controller.getModel("env", "faa", "clinic.malloy");
      expect(noGivens.sources?.map((s) => s.name)).toEqual([
         "open_src",
         "chart",
      ]);
   });

   it("refuses a caller with a locked source when the model is too large to write, since what the lock hides cannot be found", async () => {
      const { controller } = buildController({
         getType: () => "model",
         getModel: sinon.stub().resolves({
            modelPath: "clinic.malloy",
            sources: [
               {
                  name: "chart",
                  givens: [{ name: "ROLES", type: "string[]", secure: true }],
                  authorize: ["'clinician' in $ROLES"],
               },
            ],
            queries: [{ name: "q_chart", sourceName: "chart" }],
         }),
         // Too large to write: Model.servedModelDefText's undefined.
         servedModelDefText: () => undefined,
         lockOutcome: async () => "deny",
      } as Parameters<typeof buildController>[0]);
      await expect(
         controller.getModel("env", "faa", "clinic.malloy", {
            givens: { ROLES: ["billing"] },
         }),
      ).rejects.toThrow("the read is refused");
   });

   it("returns the compiled model with the file's text alongside, read on the lock-free fast path", async () => {
      const { controller, getModelFileText } = buildController({
         getType: () => "model",
         getModel: sinon.stub().resolves(COMPILED),
      });

      const result = await controller.getModel("env", "faa", "flights.malloy");

      expect(result).toEqual({
         ...COMPILED,
         imports: [],
         sourceText: SOURCE_TEXT,
      });
      expect(getModelFileText.calledOnceWithExactly("flights.malloy")).toBe(
         true,
      );
   });

   it("returns the compiled model, without the plan's facts, while the build plan is refreshing", async () => {
      const compiled = {
         modelPath: "flights.malloy",
         path: "flights.malloy",
         sources: [{ name: "flights" }],
         sourceInfos: [],
      };
      const { controller } = buildController(
         { getType: () => "model", getModel: sinon.stub().resolves(compiled) },
         sinon.stub().resolves(SOURCE_TEXT),
         {
            getBuildPlan: () => {
               throw new BuildPlanRefreshingError("extracts still planning");
            },
         },
      );
      const result = await controller.getModel("env", "faa", "flights.malloy");
      expect(result.sources).toEqual([{ name: "flights" }]);
   });

   it("still returns the compiled model when the text cannot be read", async () => {
      const { controller } = buildController(
         { getType: () => "model", getModel: sinon.stub().resolves(COMPILED) },
         sinon.stub().rejects(new Error("EACCES")),
      );

      const result = await controller.getModel("env", "faa", "flights.malloy");

      expect(result).toEqual({ ...COMPILED, imports: [] });
      expect("sourceText" in result).toBe(false);
   });

   it("refuses a file off the surface with the query route's 404, unwrapped", async () => {
      const refusal = new NotQueryableError(
         'No queryable model "orders.malloy".',
      );
      const { controller, getModelFileText } = buildController({
         getType: () => "model",
         getModel: sinon.stub().resolves(COMPILED),
         assertFileOnSurface: () => {
            throw refusal;
         },
      });

      await expect(
         controller.getModel("env", "faa", "orders.malloy"),
      ).rejects.toBe(refusal);
      expect(getModelFileText.called).toBe(false);
   });

   it("withholds the text when the model says it names something unpublished", async () => {
      const showsFileText = sinon.stub().returns(false);
      const { controller } = buildController({
         getType: () => "model",
         getModel: sinon.stub().resolves(COMPILED),
         showsFileText,
      });

      const result = await controller.getModel("env", "faa", "index.malloy");

      expect(result).toEqual({ ...COMPILED, imports: [] });
      // The decision is made on the text itself.
      expect(showsFileText.calledOnceWithExactly(SOURCE_TEXT)).toBe(true);
   });

   it("returns a file off the surface, with its text, when the caller asks to see it", async () => {
      const assertFileOnSurface = sinon
         .stub()
         .throws(new NotQueryableError('No queryable model "orders.malloy".'));
      const showsFileText = sinon.stub().returns(false);
      const { controller } = buildController({
         getType: () => "model",
         getModel: sinon.stub().resolves(COMPILED),
         assertFileOnSurface,
         showsFileText,
      });

      const result = await controller.getModel("env", "faa", "orders.malloy", {
         includeHiddenFilesAndSources: true,
      });

      // The compiled body is the model's own, curated as ever; only the 404
      // and the text's withholding are lifted.
      expect(result).toEqual({
         ...COMPILED,
         imports: [],
         sourceText: SOURCE_TEXT,
      });
      expect(assertFileOnSurface.called).toBe(false);
      expect(showsFileText.called).toBe(false);
   });

   it("keeps both checks when includeHiddenFilesAndSources is false", async () => {
      const refusal = new NotQueryableError(
         'No queryable model "orders.malloy".',
      );
      const { controller } = buildController({
         getType: () => "model",
         getModel: sinon.stub().resolves(COMPILED),
         assertFileOnSurface: () => {
            throw refusal;
         },
      });

      await expect(
         controller.getModel("env", "faa", "orders.malloy", {
            includeHiddenFilesAndSources: false,
         }),
      ).rejects.toBe(refusal);
   });

   it("still refuses a notebook before reading anything", async () => {
      const { controller, getModelFileText } = buildController({
         getType: () => "notebook",
      });

      await expect(
         controller.getModel("env", "faa", "README.malloy"),
      ).rejects.toBeInstanceOf(ModelNotFoundError);
      expect(getModelFileText.called).toBe(false);
   });
});

describe("GET …/models/{path} error mapping", () => {
   const path = `${API_PREFIX}/environments/env/packages/pkg/models/m.malloy`;
   const answer = (store: unknown) =>
      request(
         buildRouteApp({
            modelController: new ModelController(store as EnvironmentStore),
         }),
      ).get(path);
   const failingAt = (
      step: "environment" | "package" | "compile",
      error: Error,
   ) => ({
      getEnvironment: async () => {
         if (step === "environment") throw error;
         return {
            getPackage: async () => {
               if (step === "package") throw error;
               return {
                  getModel: () => ({
                     getType: () => "model",
                     assertFileOnSurface: () => {},
                     showsFileText: () => true,
                     joinTargets: () => new Set(),
                     publishedSourceIds: () => new Set(),
                     getModel: async () => {
                        throw error;
                     },
                  }),
                  hiddenSources: async () => new Set(),
                  getModelFileText: async () => "",
               };
            },
         };
      },
   });

   it.each([
      [
         "a missing environment",
         "environment",
         new EnvironmentNotFoundError("no env"),
         404,
      ],
      ["a missing package", "package", new PackageNotFoundError("no pkg"), 404],
      [
         "a model that does not compile",
         "compile",
         new ModelCompilationError({ message: "bad model" }),
         424,
      ],
      ["a Malloy error", "compile", new MalloyError("bad malloy"), 400],
   ] as const)(
      "keeps %s's status and message",
      async (_, step, error, status) => {
         const res = await answer(failingAt(step, error));
         expect(res.status).toBe(status);
         expect(res.body.message).toBe(error.message);
      },
   );

   it("answers an unknown failure 500 without its message", async () => {
      const res = await answer(
         failingAt("package", new Error("secret detail")),
      );
      expect(res.status).toBe(500);
      expect(res.text).not.toContain("secret detail");
   });
});

describe("ModelController.getModel with include", () => {
   const compiled = () => sinon.stub().resolves(COMPILED);

   it("builds every part, the served modelDef too, and reads the text when the read names none", async () => {
      const getModel = compiled();
      const { controller, getModelFileText } = buildController({
         getType: () => "model",
         getModel,
      });
      await controller.getModel("env", "faa", "flights.malloy");
      expect(getModel.firstCall.args[0]).toEqual({
         modelDef: true,
         modelInfo: true,
         sourceInfos: true,
      });
      expect(getModelFileText.called).toBe(true);
   });

   it("builds only the parts the read names, never the served modelDef, and reads no text without content", async () => {
      const getModel = compiled();
      const { controller, getModelFileText } = buildController({
         getType: () => "model",
         getModel,
      });
      const result = await controller.getModel("env", "faa", "flights.malloy", {
         include: new Set(["modelInfo"] as const),
      });
      expect(getModel.firstCall.args[0]).toEqual({
         modelDef: false,
         modelInfo: true,
         sourceInfos: false,
      });
      expect(getModelFileText.called).toBe(false);
      expect(result.sourceText).toBeUndefined();
   });

   it("reads the text when the read names content", async () => {
      const getModel = compiled();
      const { controller, getModelFileText } = buildController({
         getType: () => "model",
         getModel,
      });
      const result = await controller.getModel("env", "faa", "flights.malloy", {
         include: new Set(["content"] as const),
      });
      expect(getModel.firstCall.args[0]).toEqual({
         modelDef: false,
         modelInfo: false,
         sourceInfos: false,
      });
      expect(getModelFileText.calledOnceWithExactly("flights.malloy")).toBe(
         true,
      );
      expect(result.sourceText).toBe(SOURCE_TEXT);
   });

   it("builds no larger part and reads no text for an empty include", async () => {
      const getModel = compiled();
      const { controller, getModelFileText } = buildController({
         getType: () => "model",
         getModel,
      });
      await controller.getModel("env", "faa", "flights.malloy", {
         include: new Set(),
      });
      expect(getModel.firstCall.args[0]).toEqual({
         modelDef: false,
         modelInfo: false,
         sourceInfos: false,
      });
      expect(getModelFileText.called).toBe(false);
   });

   it("names the files the model imports, whatever the read includes", async () => {
      const { controller } = buildController(
         { getType: () => "model", getModel: compiled() },
         sinon.stub().resolves(SOURCE_TEXT),
         {},
         ["airports.malloy", "lib/carriers.malloy"],
      );
      for (const include of [undefined, new Set<never>()]) {
         const result = await controller.getModel(
            "env",
            "faa",
            "flights.malloy",
            include ? { include } : {},
         );
         expect(result.imports).toEqual([
            "airports.malloy",
            "lib/carriers.malloy",
         ]);
      }
   });
});

describe("GET …/models/{path} include", () => {
   const path = `${API_PREFIX}/environments/env/packages/pkg/models/m.malloy`;
   /** The route's answer to `query`, and the options it gave the controller. */
   async function readWith(query: string) {
      let options: { include?: ReadonlySet<string> } | undefined;
      const modelController = {
         getModel: async (
            _env: string,
            _pkg: string,
            _path: string,
            given: { include?: ReadonlySet<string> },
         ) => {
            options = given;
            return {};
         },
      };
      const res = await request(
         buildRouteApp({
            modelController: modelController as unknown as ModelController,
         }),
      ).get(`${path}${query}`);
      return { res, include: options?.include };
   }

   it("passes no include when the read names none", async () => {
      const { res, include } = await readWith("");
      expect(res.status).toBe(200);
      expect(include).toBeUndefined();
   });

   it("passes an empty include for include=", async () => {
      const { res, include } = await readWith("?include=");
      expect(res.status).toBe(200);
      expect(include && [...include]).toEqual([]);
   });

   it("passes the parts a comma-separated include lists", async () => {
      const { res, include } = await readWith("?include=modelInfo,sourceInfos");
      expect(res.status).toBe(200);
      expect(include && [...include].sort()).toEqual([
         "modelInfo",
         "sourceInfos",
      ]);
   });

   it("refuses a part it does not offer, the served modelDef among them", async () => {
      const { res, include } = await readWith("?include=modelDef");
      expect(res.status).toBe(400);
      expect(res.body.message).toContain("'modelDef'");
      expect(include).toBeUndefined();
   });

   it("refuses a repeated include", async () => {
      const { res } = await readWith("?include=content&include=modelInfo");
      expect(res.status).toBe(400);
   });
});

describe("GET …/models/{path} conditional reads", () => {
   const path = `${API_PREFIX}/environments/env/packages/pkg/models/m.malloy`;
   /** A route app whose model read answers `body(include)`. */
   function appAnswering(body: (include?: ReadonlySet<string>) => object) {
      return buildRouteApp({
         modelController: {
            getModel: async (
               _env: string,
               _pkg: string,
               _path: string,
               options: { include?: ReadonlySet<string> },
            ) => body(options.include),
         } as unknown as ModelController,
      });
   }

   it("tags the response and asks a client to revalidate before reusing it", async () => {
      const res = await request(appAnswering(() => ({ path: "m.malloy" }))).get(
         path,
      );
      expect(res.status).toBe(200);
      expect(res.headers.etag).toMatch(/^W\/".+"$/);
      expect(res.headers["cache-control"]).toBe("private, no-cache");
   });

   it("answers 304 with no body when the client holds the same response", async () => {
      const app = appAnswering(() => ({ path: "m.malloy", sources: [] }));
      const first = await request(app).get(path);
      const again = await request(app)
         .get(path)
         .set("If-None-Match", first.headers.etag);
      expect(again.status).toBe(304);
      expect(again.text ?? "").toBe("");
   });

   it("answers 200 with a new tag when the response changed", async () => {
      let version = 1;
      const app = appAnswering(() => ({ path: "m.malloy", version }));
      const first = await request(app).get(path);
      version = 2;
      const again = await request(app)
         .get(path)
         .set("If-None-Match", first.headers.etag);
      expect(again.status).toBe(200);
      expect(again.headers.etag).not.toBe(first.headers.etag);
   });

   it("tags reads of different parts differently", async () => {
      const app = appAnswering((include) => ({
         path: "m.malloy",
         ...(include?.has("modelInfo") ? { modelInfo: "{}" } : {}),
      }));
      const full = await request(app).get(`${path}?include=modelInfo`);
      const none = await request(app).get(`${path}?include=`);
      expect(full.headers.etag).not.toBe(none.headers.etag);
      const crossed = await request(app)
         .get(`${path}?include=`)
         .set("If-None-Match", full.headers.etag);
      expect(crossed.status).toBe(200);
   });
});
