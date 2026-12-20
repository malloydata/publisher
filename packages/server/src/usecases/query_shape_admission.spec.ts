// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A malformed query (ad-hoc text beside a `sourceName`) is refused for its
 * shape only once the surface check and `#(authorize)` admit the request:
 * a file off the package's surface, or a source whose `#(authorize)` denies
 * the caller, answers exactly as a well-formed request to it would, on REST
 * and MCP alike, and is not counted on the query histogram. Otherwise the
 * shape's 400 would tell a caller which hidden file names exist. A row-level
 * `#(access_filter)` is decided after the shape, as before.
 */
import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import { internalErrorToHttpError } from "../errors";
import { logger } from "../logger";
import { registerExecuteQueryTool } from "../mcp/tools/execute_query_tool";
import { QuerySlots } from "../service/query/query_concurrency";
import type {
   McpExposureReader,
   PackageLookup,
} from "../service/server_root/environment_ports";
import { resetInstrumentsForTesting } from "../telemetry";
import { startMetricsHarness } from "../test_helpers/metrics_harness";
import { fakeOf } from "../test_helpers/store_fakes";
import {
   loadTempPackage,
   type LoadedTempPackage,
} from "../test_helpers/temp_package";
import { type QueryCommand, QueryUseCase, REST_QUERY_OPTIONS } from "./query";

let temp: LoadedTempPackage;
let store: PackageLookup & McpExposureReader;

beforeAll(async () => {
   temp = await loadTempPackage({
      "base.malloy": `source: base_source is duckdb.sql("select 1 as id")`,
      "index.malloy": `##! experimental.givens
given: ROLES :: string[]
import "base.malloy"
source: open_src is duckdb.sql("select 1 as id") extend { measure: n is count() }
#(authorize) 'clinician' in $ROLES
source: chart is duckdb.sql("select 1 as id") extend { measure: n is count() }
export { open_src, chart }`,
   });
   const environment = {
      assertCanAdmitQuery: () => {},
      getPackage: async () => temp.pkg,
      getApiConnection: () => {
         throw new Error("no such connection");
      },
   };
   store = fakeOf<PackageLookup & McpExposureReader>({
      getEnvironment: async () => environment,
      mcpIncludeHiddenFilesAndSources: false,
   });
});

afterAll(async () => {
   await temp.cleanup();
});

const quiet = () => [
   spyOn(logger, "info").mockImplementation(() => logger),
   spyOn(logger, "warn").mockImplementation(() => logger),
   spyOn(logger, "error").mockImplementation(() => logger),
];

const HIDDEN_WELL_FORMED = { query: "run: base_source -> { select: id }" };
const HIDDEN_MALFORMED = { ...HIDDEN_WELL_FORMED, sourceName: "base_source" };
const DENIED_MALFORMED = {
   query: "run: chart -> { aggregate: n }",
   sourceName: "chart",
   givens: { ROLES: ["intern"] },
};

/** The REST answer to `fields` against `modelPath`, as the route maps it. */
async function rest(modelPath: string, fields: Partial<QueryCommand>) {
   const err = await new QueryUseCase(store, new QuerySlots())
      .run(
         {
            environmentName: "env",
            packageName: "pkg",
            modelPath,
            identity: {},
            ...fields,
         },
         { ...REST_QUERY_OPTIONS, shape: "full" },
         (o) => o,
      )
      .then(() => undefined)
      .catch((e: unknown) => e as Error);
   if (!err) throw new Error("expected a refusal");
   const { status, json } = internalErrorToHttpError(err, { log: false });
   return { status, json };
}

/** MCP's answer: the tool result, or the protocol error's message. */
async function mcp(modelPath: string, fields: Record<string, unknown>) {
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
      new QueryUseCase(store, new QuerySlots()),
   );
   return handler!({
      environmentName: "env",
      packageName: "pkg",
      modelPath,
      ...fields,
   })
      .then((result) => ({ result }))
      .catch((e: unknown) => ({ thrown: (e as Error).message }));
}

async function samples(run: () => Promise<unknown>) {
   const metrics = await startMetricsHarness();
   resetInstrumentsForTesting();
   try {
      await run();
      return (await metrics.collectHistogram("malloy_model_query_duration"))
         .count;
   } finally {
      await metrics.shutdown();
      resetInstrumentsForTesting();
   }
}

describe("a malformed query is refused for its shape only once admitted", () => {
   it("REST: a hidden file answers as a well-formed request to it does (its 404), and is not counted", async () => {
      const spies = quiet();
      try {
         let hidden: Awaited<ReturnType<typeof rest>> | undefined;
         const count = await samples(async () => {
            hidden = await rest("base.malloy", HIDDEN_MALFORMED);
         });
         // The surface's own 404, word for word: in a package with no gate
         // it explains the surface, in a gated one it reads as a missing file.
         expect(hidden).toEqual(await rest("base.malloy", HIDDEN_WELL_FORMED));
         expect(hidden!.status).toBe(404);
         expect(count).toBe(0);
      } finally {
         for (const s of spies) s.mockRestore();
      }
   });

   it("MCP: a hidden file answers as a well-formed request to it does, and is not counted", async () => {
      const spies = quiet();
      try {
         let malformed: unknown;
         const count = await samples(async () => {
            malformed = await mcp("base.malloy", HIDDEN_MALFORMED);
         });
         expect(malformed).toEqual(
            await mcp("base.malloy", HIDDEN_WELL_FORMED),
         );
         expect(JSON.stringify(malformed)).not.toContain("cannot be sent");
         expect(count).toBe(0);
      } finally {
         for (const s of spies) s.mockRestore();
      }
   });

   it("REST: a source whose #(authorize) denies the caller answers its gate's refusal, not the shape's 400", async () => {
      const spies = quiet();
      try {
         let denied: Awaited<ReturnType<typeof rest>> | undefined;
         const count = await samples(async () => {
            denied = await rest("index.malloy", DENIED_MALFORMED);
         });
         expect([403, 404]).toContain(denied!.status);
         expect(count).toBe(0);
      } finally {
         for (const s of spies) s.mockRestore();
      }
   });

   it("MCP: a source whose #(authorize) denies the caller answers its gate's refusal, not InvalidParams", async () => {
      const spies = quiet();
      try {
         let denied: unknown;
         const count = await samples(async () => {
            denied = await mcp("index.malloy", DENIED_MALFORMED);
         });
         expect(denied).not.toHaveProperty("thrown");
         expect(JSON.stringify(denied)).not.toContain("cannot be sent");
         expect(JSON.stringify(denied)).toMatch(
            /restricted|denied|not queryable|ACCESS_DENIED/i,
         );
         expect(count).toBe(0);
      } finally {
         for (const s of spies) s.mockRestore();
      }
   });

   it("REST and MCP: an admitted malformed request is the shape's 400, counted once", async () => {
      const spies = quiet();
      try {
         const restCount = await samples(async () => {
            const answer = await rest("index.malloy", {
               query: "run: open_src -> { aggregate: n }",
               sourceName: "open_src",
            });
            expect(answer.status).toBe(400);
         });
         expect(restCount).toBe(1);
         const mcpCount = await samples(async () => {
            const answer = await mcp("index.malloy", {
               query: "run: open_src -> { aggregate: n }",
               sourceName: "open_src",
            });
            expect(answer).toMatchObject({
               thrown: expect.stringContaining(
                  "`sourceName` cannot be sent with `query`",
               ),
            });
         });
         expect(mcpCount).toBe(1);
      } finally {
         for (const s of spies) s.mockRestore();
      }
   });
});
