// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   afterAll,
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   spyOn,
} from "bun:test";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import type { McpServer } from "@modelcontextprotocol/server";
import { SpanStatusCode } from "@opentelemetry/api";
import {
   BasicTracerProvider,
   InMemorySpanExporter,
   SimpleSpanProcessor,
} from "@opentelemetry/sdk-trace-node";
import { logger } from "../logger";
import { PackageNotFoundError } from "../errors";
import { resetInstrumentsForTesting } from "../telemetry";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "../test_helpers/metrics_harness";
import { getNotFoundError } from "./error_messages";
import { initializeMcpServer } from "./server";
import {
   instrumentTool,
   registerGuardedTool,
   resultChars,
   storedArguments,
} from "./register_tool";
import type { ToolResult } from "./tool_response";
import { markStarting, startEnded } from "../starting";
import { mcpServicesFor } from "../test_helpers/mcp_services";

/** A real server over the in-memory transport, its store answering `getStatus`. */
async function connectedClient(getStatus: () => Promise<unknown>) {
   const server = initializeMcpServer(mcpServicesFor({ getStatus }));
   const [clientTransport, serverTransport] =
      InMemoryTransport.createLinkedPair();
   await server.connect(serverTransport);
   const client = new Client({ name: "telemetry-test", version: "0.0.0" });
   await client.connect(clientTransport);
   return client;
}

const exitLines = (spy: { mock: { calls: unknown[][] } }) =>
   spy.mock.calls.filter((args) => args[0] === "MCP tool call");

const answer = (isError: boolean): ToolResult => ({ isError, content: [] });

describe("MCP tool telemetry", () => {
   let harness: MetricsHarness;
   const exporter = new InMemorySpanExporter();
   const provider = new BasicTracerProvider({
      spanProcessors: [new SimpleSpanProcessor(exporter)],
   });
   // The provider's own tracer: a global one may already be registered.
   const tracer = provider.getTracer("test");

   beforeEach(async () => {
      harness = await startMetricsHarness();
      resetInstrumentsForTesting();
      exporter.reset();
   });
   afterEach(async () => {
      await harness.shutdown();
      resetInstrumentsForTesting();
   });
   afterAll(async () => {
      await provider.shutdown();
   });

   it.each([
      ["ok", false],
      ["error", true],
   ] as const)(
      "records an %s call with its tool name, in one span",
      async (outcome, isError) => {
         await instrumentTool(
            "get_status",
            async () => answer(isError),
            tracer,
         )({}, {});
         expect(
            await harness.collectCounter("publisher_mcp_tool_calls_total", {
               tool: "get_status",
               outcome,
            }),
         ).toBe(1);
         const duration = await harness.collectHistogram(
            "publisher_mcp_tool_duration_ms",
            { tool: "get_status", outcome },
         );
         expect(duration.count).toBe(1);
         const [span] = exporter.getFinishedSpans();
         expect(span?.name).toBe("publisher.mcp.tool");
         expect(span?.attributes).toEqual({
            "mcp.tool.name": "get_status",
            "mcp.tool.outcome": outcome,
         });
      },
   );

   it("records a call its client cancelled as cancelled, answered or thrown", async () => {
      const cancelled = new AbortController();
      cancelled.abort();
      await instrumentTool(
         "execute_query",
         async () => answer(true),
         tracer,
      )({}, { signal: cancelled.signal });
      await expect(
         instrumentTool(
            "execute_query",
            async () => {
               throw new Error("aborted");
            },
            tracer,
         )({}, { signal: cancelled.signal }),
      ).rejects.toThrow("aborted");
      expect(
         await harness.collectCounter("publisher_mcp_tool_calls_total", {
            tool: "execute_query",
            outcome: "cancelled",
         }),
      ).toBe(2);
   });

   it("records a throwing handler as an exception and rethrows", async () => {
      const info = spyOn(logger, "info");
      try {
         await expect(
            instrumentTool(
               "execute_query",
               async () => {
                  throw new Error("boom");
               },
               tracer,
            )({}, {}),
         ).rejects.toThrow("boom");
         const [line] = exitLines(info);
         expect(line?.[1]).toMatchObject({
            tool: "execute_query",
            outcome: "exception",
         });
      } finally {
         info.mockRestore();
      }
      expect(
         await harness.collectCounter("publisher_mcp_tool_calls_total", {
            tool: "execute_query",
            outcome: "exception",
         }),
      ).toBe(1);
      const [span] = exporter.getFinishedSpans();
      expect(span?.status.code).toBe(SpanStatusCode.ERROR);
   });

   it("passes the handler's arguments and result through unchanged", async () => {
      const result = answer(false);
      let seen: unknown[] = [];
      const extra = { signal: new AbortController().signal };
      const handler = instrumentTool<{ a: never }>(
         "compile_model",
         async (...args) => {
            seen = args;
            return result;
         },
         tracer,
      );
      expect(await handler({ a: 1 } as never, extra)).toBe(result);
      expect(seen).toEqual([{ a: 1 }, extra]);
   });

   it("answers a guarded tool's throw as a classified error and logs it at warn", async () => {
      let handler:
         | ((params: unknown, extra: unknown) => Promise<ToolResult>)
         | undefined;
      registerGuardedTool(
         {
            registerTool: (_n: string, _config: unknown, h: typeof handler) => {
               handler = h;
            },
         } as unknown as McpServer,
         {
            name: "get_thing",
            description: "d",
            inputSchema: {},
            op: "getThing",
            failed: "lookup failed",
            uri: () => "malloy://environment/home#getThing",
            identifier: () => "env/pkg",
            logFields: () => ({ packageName: "pkg" }),
            errorPayload: { things: [] },
            run: async () => {
               throw new PackageNotFoundError("gone");
            },
         },
      );
      const warn = spyOn(logger, "warn");
      let result: ToolResult;
      try {
         result = await handler!({}, {});
         const calls = warn.mock.calls as unknown[][];
         expect(
            calls.filter((c) => c[0] === "[MCP Tool getThing] lookup failed"),
         ).toEqual([
            [
               "[MCP Tool getThing] lookup failed",
               { packageName: "pkg", error: "gone" },
            ],
         ]);
      } finally {
         warn.mockRestore();
      }
      const details = getNotFoundError("env/pkg");
      expect(result.isError).toBe(true);
      expect(result.content[0]).toMatchObject({
         resource: { uri: "malloy://environment/home#getThing" },
      });
      expect(
         JSON.parse(
            (result.content[0] as { resource: { text: string } }).resource.text,
         ),
      ).toEqual({
         error: details.message,
         reason: "PACKAGE_NOT_FOUND",
         retry: "other_replica",
         scope: "copy",
         suggestions: details.suggestions,
         things: [],
      });
   });

   describe("over the MCP protocol", () => {
      it.each([
         [
            "ok",
            async () => ({ environments: [], operationalState: "serving" }),
         ],
         [
            "error",
            async () => {
               throw new Error("store down");
            },
         ],
      ] as const)(
         "a get_status call that answers %s records one call, one duration and one exit line",
         async (outcome, getStatus) => {
            const client = await connectedClient(getStatus);
            const info = spyOn(logger, "info");
            try {
               await client.callTool({ name: "get_status", arguments: {} });
               const lines = exitLines(info);
               expect(lines).toHaveLength(1);
               const fields = lines[0]![1] as Record<string, unknown>;
               expect(Object.keys(fields).sort()).toEqual([
                  "durationMs",
                  "outcome",
                  "tool",
               ]);
               expect(fields).toMatchObject({ tool: "get_status", outcome });
               expect(Number.isInteger(fields.durationMs)).toBe(true);
            } finally {
               info.mockRestore();
               await client.close();
            }
            expect(
               await harness.collectAttributes(
                  "publisher_mcp_tool_calls_total",
               ),
            ).toEqual([{ tool: "get_status", outcome }]);
            expect(
               await harness.collectAttributes(
                  "publisher_mcp_tool_duration_ms",
               ),
            ).toEqual([{ tool: "get_status", outcome }]);
         },
      );
   });
});

describe("while the server starts", () => {
   afterEach(startEnded);

   it("a tool that reads an environment asks for a retry, and get_status answers", async () => {
      markStarting();
      const client = await connectedClient(async () => ({
         environments: [],
         operationalState: "initializing",
         startup: { versions: 9, done: 4 },
      }));
      const call = async (name: string) => {
         const { isError, content } = await client.callTool({
            name,
            arguments: {},
         });
         return [isError ?? false, JSON.stringify(content)] as const;
      };
      const [refused, why] = await call("list_packages");
      expect(refused).toBe(true);
      expect(why).toContain("SERVER_STARTING");
      const [failed, status] = await call("get_status");
      expect(failed).toBe(false);
      expect(status.replaceAll("\\", "")).toMatch(
         /"startup":\s*\{(n|\s)*"versions":\s*9/,
      );
      await client.close();
   });
});

describe("storedArguments", () => {
   const SECRET = "SECRET";

   it.each([
      [
         "execute_query's givens and filterParams",
         {
            sourceName: "orders",
            givens: { TENANTS: [SECRET] },
            filterParams: { region: SECRET },
         },
         {
            sourceName: "orders",
            givens: { TENANTS: "?" },
            filterParams: { region: "?" },
         },
      ],
      [
         "get_context's givens and snake-case filter_params",
         {
            search_targets: [{ target_type: "measure", search_text: "count" }],
            givens: { TENANTS: [SECRET] },
            filter_params: { region: [SECRET] },
         },
         {
            search_targets: [{ target_type: "measure", search_text: "count" }],
            givens: { TENANTS: "?" },
            filter_params: { region: "?" },
         },
      ],
      [
         "report_api's givens and filterParams nested under body",
         {
            operation: "query",
            body: {
               queryName: "by_tenant",
               givens: { TENANTS: [SECRET] },
               filterParams: { region: SECRET },
            },
         },
         {
            operation: "query",
            body: {
               queryName: "by_tenant",
               givens: { TENANTS: "?" },
               filterParams: { region: "?" },
            },
         },
      ],
      [
         "show_report's givens",
         { path: "sales.malloy", givens: { CATEGORY: SECRET } },
         { path: "sales.malloy", givens: { CATEGORY: "?" } },
      ],
      [
         "a value-bearing key that is not an object",
         { givens: SECRET, body: [{ filter_params: [SECRET] }] },
         { givens: "?", body: [{ filter_params: "?" }] },
      ],
   ])("redacts %s", (_label, params, expected) => {
      const stored = storedArguments(params);
      expect(JSON.parse(stored)).toEqual(expected);
      expect(stored).not.toContain(SECRET);
   });

   it("keeps arguments with no value-bearing key as they are", () => {
      expect(storedArguments({ query: "run: a -> b", givens: null })).toBe(
         '{"query":"run: a -> b","givens":null}',
      );
      expect(storedArguments(undefined)).toBe("null");
   });

   it("masks a credential inside an argument's text, such as a signed URL in Malloy", () => {
      const source =
         "source: t is duckdb.table('https://acct.blob.core.windows.net/c/f.parquet?sv=2021-08-06&sig=" +
         SECRET +
         "&se=2030')";
      const stored = storedArguments({ source, modelPath: "m.malloy" });
      expect(stored).not.toContain(SECRET);
      expect(JSON.parse(stored).modelPath).toBe("m.malloy");
   });

   it("masks a credential the log line would mask", () => {
      const stored = storedArguments({
         connection: { name: "pg", password: SECRET },
      });
      expect(stored).not.toContain(SECRET);
      expect(JSON.parse(stored).connection.name).toBe("pg");
   });
});

describe("resultChars", () => {
   it("counts text blocks and an embedded resource's text", () => {
      expect(
         resultChars({
            content: [
               {
                  type: "resource",
                  resource: {
                     uri: "malloy://x",
                     mimeType: "application/json",
                     text: "12345",
                  },
               },
               { type: "text", text: "abc" },
            ],
         } as ToolResult),
      ).toBe(8);
      expect(resultChars(undefined)).toBeUndefined();
   });
});
