// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { unrecordedAudit } from "../service/governance/access_record";
import type * as Malloy from "@malloydata/malloy-interfaces";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import sinon from "sinon";
import {
   BadRequestError,
   ModelNotFoundError,
   QueryCancelledError,
} from "../errors";
import {
   loadTempPackage,
   type LoadedTempPackage,
} from "../test_helpers/temp_package";
import { QueryUseCase } from "../usecases/query";
import { QuerySlots } from "../service/query/query_concurrency";
import type { QueryRequest as ModelQueryRequest } from "../service/query/model_query_request";
import { QueryController, type QueryRequest } from "./query.controller";
import { fakeOf } from "../test_helpers/store_fakes";
import type { PackageLookup } from "../service/server_root/environment_ports";

/**
 * Real Malloy results, so the render-tag validator reads what a model really
 * returns: a field with an unknown tag, a field with a Publisher-owned one, and
 * a renderer child tag on the query's own (root) field.
 */
let tagged: Malloy.Result;
let rootColspan: Malloy.Result;
let plain: Malloy.Result;
let temp: LoadedTempPackage;

beforeAll(async () => {
   temp = await loadTempPackage({
      "m.malloy": "source: s is duckdb.sql('select 1 as a')\n",
   });
   const model = temp.pkg.getModel("m.malloy")!;
   const run = async (query: string) =>
      (await model.runQuery(unrecordedAudit(), { query })).result;
   tagged = await run(
      "run: s -> {\n # bogus_tag\n group_by: a\n # drill\n aggregate: n is count() }",
   );
   rootColspan = await run("# colspan=2\nrun: s -> { group_by: a }");
   plain = await run("run: s -> { group_by: a }");
});

afterAll(async () => {
   await temp.cleanup();
});

function controllerWith({
   result = plain,
   model = true,
   carriesReportTag = false,
   path,
}: {
   result?: Malloy.Result;
   model?: boolean;
   carriesReportTag?: boolean;
   path?: unknown;
} = {}) {
   const runQuery = sinon.stub().resolves({
      ...(path ? { path } : {}),
      result,
      serializedResult: "SERIALIZED",
      rowLimit: 10,
      rowLimitSource: "server_default",
      queryCorrelationId: "corr-1",
      servedFrom: "database",
      executionTimeMs: 12,
      queryCostBytes: 345,
   });
   const fakeModel = {
      runQuery,
      carriesReportTag: () => carriesReportTag,
      assertFileOnSurface: () => {},
   };
   const pkg = {
      getModel: () => (model ? fakeModel : undefined),
      getDeclaredQueryMetadata: () => null,
      // A package with no published versions.
      getVersionId: () => undefined,
   };
   const getEnvironment = sinon.stub().resolves({
      assertCanAdmitQuery: () => {},
      getPackage: async () => pkg,
      getApiConnection: () => {
         throw new Error("no such connection");
      },
   });
   const store = fakeOf<PackageLookup>({ getEnvironment });
   return {
      controller: new QueryController(
         new QueryUseCase(store, new QuerySlots()),
      ),
      runQuery,
      getEnvironment,
   };
}

/** getQuery with only the fields a case varies; the rest left default. */
function run(controller: QueryController, opts: Partial<QueryRequest> = {}) {
   return controller.getQuery(
      {
         environmentName: "env",
         packageName: "pkg",
         modelPath: "m.malloy",
         query: "run: s -> { group_by: a }",
         identity: {},
         ...opts,
      },
      { querySlotLabel: "spec" },
   );
}

describe("QueryController.getQuery", () => {
   it("keeps the SQL that read the table out of a compact response, and in the full one", async () => {
      const path = {
         query: { sourceName: "s" },
         servedBy: {
            kind: "materialized",
            tier: "database",
            tableId: "t1",
            mode: "simulated",
            measuredOn: "live",
            tableSql: "SELECT region FROM pg.t1",
         },
         considered: [],
         notConsidered: [],
         warnings: [],
      };
      const { controller } = controllerWith({ path });
      const compact = await run(controller, { compactJson: true });
      expect(compact.path?.servedBy).toEqual({
         kind: "materialized",
         tier: "database",
         tableId: "t1",
         mode: "simulated",
         measuredOn: "live",
      });
      expect(JSON.stringify(compact)).not.toContain("tableSql");
      const full = await run(controller);
      expect(full.path?.servedBy.tableSql).toBe("SELECT region FROM pg.t1");
      expect(full.path?.servedBy.mode).toBe("simulated");
   });

   it.each([
      ["a non-object queryMetadata", { queryMetadata: "team=x" }],
      ["a non-string metadata value", { queryMetadata: { team: 1 } }],
      ["an unknown queryClass", { queryClass: "bogus" }],
   ])(
      "refuses %s with a 400, before touching the environment",
      async (_, metadata) => {
         const { controller, getEnvironment } = controllerWith();
         await expect(run(controller, metadata)).rejects.toBeInstanceOf(
            BadRequestError,
         );
         expect(getEnvironment.called).toBe(false);
      },
   );

   // A REST body is untyped: a non-string reached the model and answered 500.
   it.each([
      ["query", { query: { text: "run: s -> { group_by: a }" } }],
      ["query", { query: 42 }],
      ["sourceName", { sourceName: ["s"] }],
      ["queryName", { queryName: { name: "q" } }],
   ])(
      "refuses a non-string %s with a 400 naming it, before touching the environment",
      async (field, body) => {
         const { controller, getEnvironment } = controllerWith();
         const error = await run(
            controller,
            body as unknown as Partial<QueryRequest>,
         ).catch((e) => e);
         expect(error).toBeInstanceOf(BadRequestError);
         expect(error.message).toBe(`${field} must be a string`);
         expect(getEnvironment.called).toBe(false);
      },
   );

   it("still reads a null query as absent", async () => {
      const { controller, runQuery } = controllerWith();
      await run(controller, {
         query: null as unknown as string,
         sourceName: "s",
         queryName: "q",
      });
      expect(runQuery.called).toBe(true);
   });

   it("answers a missing model with a plain 404", async () => {
      const { controller } = controllerWith({ model: false });
      const error = await run(controller).catch((e) => e);
      expect(error).toBeInstanceOf(ModelNotFoundError);
      expect(error.message).toBe('No queryable model "m.malloy".');
   });

   it("maps the model's answer into the response", async () => {
      const { controller } = controllerWith();
      expect(await run(controller)).toEqual({
         result: "SERIALIZED",
         resource:
            "/api/v0/environments/env/packages/pkg/models/m.malloy/query",
         renderLogs: undefined,
         queryRowLimit: 10,
         queryRowLimitSource: "server_default",
         queryCorrelationId: "corr-1",
         servedFrom: "database",
         executionTimeMs: 12,
         queryCostBytes: 345,
      });
   });

   it("passes the result shape, flags and request metadata through to the model", async () => {
      const { controller, runQuery } = controllerWith();
      await run(controller, {
         compactJson: true,
         bypassAuthorize: true,
         includeHiddenFilesAndSources: true,
         queryMetadata: { team: "x" },
         queryClass: "interactive",
      });
      await run(controller);
      const [compact, full] = runQuery.getCalls().map((c) => ({
         request: c.args[1],
         privileges: c.args[2],
      }));
      expect(compact.request.responseShape).toBe("compact");
      expect(compact.privileges).toMatchObject({
         bypassAuthorize: true,
         includeHiddenFilesAndSources: true,
      });
      expect(full.request.responseShape).toBe("full");
      // Ungranted privileges arrive as `false` (QueryPrivileges.of), never unset.
      expect(full.privileges).toMatchObject({
         bypassAuthorize: false,
         includeHiddenFilesAndSources: false,
      });
      expect(compact.request.queryMetadataInput).toMatchObject({
         request: { team: "x" },
         queryClass: "interactive",
         environment: "env",
         correlationId: expect.any(String),
      });
   });

   it("cancels the model's query when the client goes away", async () => {
      const { controller, runQuery } = controllerWith();
      const client = new AbortController();
      let seen: AbortSignal | undefined;
      runQuery.callsFake(
         async (_audit: unknown, request: ModelQueryRequest) => {
            seen = request.abortSignal;
            client.abort("client gone");
            return { result: plain, serializedResult: "S" };
         },
      );
      // Answered as cancelled although the run resolved: nobody reads it.
      await expect(
         run(controller, { clientSignal: client.signal }),
      ).rejects.toBeInstanceOf(QueryCancelledError);
      expect(seen?.aborted).toBe(true);
      expect(seen?.reason).toBe("client gone");
   });

   it.each([
      [
         "keeps an unknown tag, drops a Publisher-owned one",
         "tagged",
         false,
         ["bogus_tag"],
      ],
      [
         "keeps a root child tag outside a report",
         "rootColspan",
         false,
         ["colspan"],
      ],
      ["drops a root child tag in a report", "rootColspan", true, []],
   ] as const)("render logs: %s", async (_, which, carriesReportTag, kept) => {
      const result = which === "tagged" ? tagged : rootColspan;
      const { controller } = controllerWith({ result, carriesReportTag });
      const { renderLogs } = await run(controller);
      const tags = (renderLogs ?? []).map(
         (log) => /Unknown render tag '([^']+)'/.exec(log.message ?? "")?.[1],
      );
      expect(tags).toEqual([...kept]);
      // No logs at all is absent, not an empty array.
      if (kept.length === 0) expect(renderLogs).toBeUndefined();
   });
});
