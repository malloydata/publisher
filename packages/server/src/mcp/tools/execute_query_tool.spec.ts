// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { MalloyError } from "@malloydata/malloy";
import { ErrorCode, McpError } from "@modelcontextprotocol/sdk/types.js";
import { isMcpIncludeHiddenFilesAndSources } from "../../config";
import { logger } from "../../logger";
import { registerExecuteQueryTool } from "./execute_query_tool";
import { QuerySlots } from "../../query_concurrency";
import { QueryUseCase } from "../../usecases/query";
import {
   PackageLoadPool,
   __setPackageLoadPoolForTests,
} from "../../package_load/package_load_pool";
import type { EnvironmentStore } from "../../service/environment_store";
import { Package } from "../../service/package";
import type {
   QueryPrivileges,
   QueryRequest,
} from "../../service/model_query_request";
import { withSettings } from "../../test_helpers/settings_env";
import type { ModelQueryMetadataInput } from "../../service/model";
import {
   EnvironmentNotFoundError,
   NotQueryableError,
   OffSurfaceError,
   PackageVersionError,
   QueryTimeoutError,
   ResultTruncatedError,
   ServiceUnavailableError,
} from "../../errors";

// Capture the handler registerExecuteQueryTool passes to McpServer.registerTool, so it
// can be exercised against a mocked EnvironmentStore. Mirrors the pattern in
// compile_tool.spec.ts and reload_package_tool.spec.ts.
type Handler = (params: Record<string, unknown>) => Promise<{
   isError?: boolean;
   content: Array<{
      type?: string;
      text?: string;
      resource?: { text: string };
   }>;
}>;

/**
 * A server root whose publisher.config.json has the given `mcp` block. With no
 * argument there is no config file at all, which is what a test that does not
 * care about the setting gets.
 */
const serverRoots: string[] = [];
function serverRootWith(mcp?: unknown): string {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "publisher-mcp-config-"));
   serverRoots.push(dir);
   if (mcp !== undefined) {
      fs.writeFileSync(
         path.join(dir, "publisher.config.json"),
         JSON.stringify({ frozenConfig: false, environments: [], mcp }),
      );
   }
   return dir;
}
afterAll(() => {
   for (const dir of serverRoots)
      fs.rmSync(dir, { recursive: true, force: true });
});

const AUTHORING = { includeHiddenFilesAndSources: true };

function captureTool(
   store: Partial<EnvironmentStore>,
   serverRootPath: string = serverRootWith(),
): {
   handler: Handler;
   shape: Record<string, unknown>;
} {
   let handler: Handler | undefined;
   let shape: Record<string, unknown> | undefined;
   const fakeServer = {
      registerTool: (
         _name: string,
         { inputSchema: s }: { inputSchema: Record<string, unknown> },
         h: Handler,
      ) => {
         shape = s;
         handler = h;
      },
   };
   // Registered with the settings read from this server root, so a tool that
   // read the config itself, rather than the store, would see it.
   withSettings({ cwd: serverRootPath }, () => {
      const registered = {
         // What EnvironmentStore's constructor reads from the config, once.
         mcpIncludeHiddenFilesAndSources: isMcpIncludeHiddenFilesAndSources(),
         ...store,
         serverRootPath,
      } as EnvironmentStore;
      registerExecuteQueryTool(
         fakeServer as never,
         registered,
         new QueryUseCase(registered, new QuerySlots()),
      );
   });
   if (!handler || !shape) throw new Error("handler was not registered");
   return { handler, shape };
}

function captureHandler(store: Partial<EnvironmentStore>): Handler {
   return captureTool(store).handler;
}

function parse(result: { content: Array<{ resource?: { text: string } }> }) {
   return JSON.parse(result.content[0].resource!.text);
}

/**
 * A store whose model loads cleanly and whose QUERY throws.
 *
 * The throw has to originate inside the tool's own try block to pin anything.
 * getModelForQuery already homes a back-pressure error from
 * `environment.assertCanAdmitQuery()`, which runs outside it, so a test that
 * trips that path passes even with the catch's classifyToolError call reverted.
 * Failing at runQuery puts the error where QuerySlots.tryAcquire's
 * ServiceUnavailableError lands, which is the case that was reported.
 */
function storeWhoseQueryThrows(error: unknown): Partial<EnvironmentStore> {
   return {
      getEnvironment: async () =>
         ({
            assertCanAdmitQuery: () => undefined,
            getPackage: async () => ({
               // A package with no published versions.
               getVersionId: () => undefined,
               // The tool reads the package's own declared bag as the
               // least-specific author layer.
               getDeclaredQueryMetadata: () => null,
               getModel: () => ({
                  getType: () => "model",
                  getCompilationError: () => undefined,
                  carriesReportTag: () => false,
                  getModel: async () => ({}),
                  runQuery: async () => {
                     throw error;
                  },
               }),
            }),
         }) as never,
   };
}

/**
 * A store whose query SUCCEEDS, capturing the per-query metadata input the tool
 * built. `connections` becomes the environment's connection config, so a test
 * can pin what the connection layers resolved to.
 */
function storeCapturingMetadata(
   connections: Record<
      string,
      {
         queryMetadata?: Record<string, string>;
         queryMetadataEnforced?: Record<string, string>;
      }
   > = {},
   versionId?: string,
): {
   store: Partial<EnvironmentStore>;
   captured: () => ModelQueryMetadataInput | undefined;
   capturedShape: () => string | undefined;
   capturedPrivileges: () => QueryPrivileges | undefined;
} {
   let captured: ModelQueryMetadataInput | undefined;
   let capturedShape: string | undefined;
   let capturedPrivileges: QueryPrivileges | undefined;
   const store: Partial<EnvironmentStore> = {
      getEnvironment: async () =>
         ({
            assertCanAdmitQuery: () => undefined,
            getApiConnection: (name: string) => {
               const connection = connections[name];
               if (!connection) throw new Error(`no connection ${name}`);
               return connection;
            },
            getPackage: async () => ({
               // The tool reads the package's own declared bag as the
               // least-specific author layer.
               getVersionId: () => versionId,
               getDeclaredQueryMetadata: () => null,
               getModel: () => ({
                  getType: () => "model",
                  getCompilationError: () => undefined,
                  carriesReportTag: () => false,
                  getModel: async () => ({}),
                  runQuery: async (
                     _audit: unknown,
                     request: QueryRequest,
                     privileges?: QueryPrivileges,
                  ) => {
                     capturedPrivileges = privileges;
                     captured = request.queryMetadataInput;
                     capturedShape = request.responseShape;
                     return {
                        result: {
                           schema: { fields: [] },
                           connection_name: "warehouse",
                        },
                        compactResult: [{ c: 1 }],
                        rowLimit: 1000,
                        rowLimitSource: "server_default",
                        queryCorrelationId: "corr-1",
                     };
                  },
               }),
            }),
         }) as never,
   };
   return {
      store,
      captured: () => captured,
      capturedShape: () => capturedShape,
      capturedPrivileges: () => capturedPrivileges,
   };
}

const args = {
   environmentName: "env",
   packageName: "pkg",
   modelPath: "m.malloy",
   query: "run: a -> { aggregate: c is count() }",
};

describe("execute_query error classification", () => {
   it("names an unknown environment and the ones that exist", async () => {
      // Goes through getModelForQuery's own catch, not the tool's, so it is
      // pinned separately from the other tools.
      const handler = captureHandler({
         getEnvironment: async () => {
            throw new EnvironmentNotFoundError(
               'Environment "analytics" could not be resolved to a path.',
               {
                  environmentName: "analytics",
                  availableEnvironments: ["default"],
               },
            );
         },
      });
      const parsed = parse(
         await handler({ ...args, environmentName: "analytics" }),
      );
      expect(parsed.error).toBe(
         "Environment 'analytics' not found. Available environments: default. Use a name from list_packages.",
      );
   });

   it("tells an at-capacity caller to retry, not to check its Malloy", async () => {
      // The reported bug. The slot is taken inside the tool's try, so at
      // the concurrency cap its ServiceUnavailableError landed in a catch that
      // funnelled everything through the Malloy helper: a 503 told the agent to
      // go verify its syntax. This is the assertion that fails if the catch
      // stops routing through classifyToolError.
      const handler = captureHandler(
         storeWhoseQueryThrows(
            new ServiceUnavailableError("Memory limit reached"),
         ),
      );
      const parsed = parse(await handler(args));
      expect(parsed.error).toContain("Memory limit reached");
      expect(JSON.stringify(parsed.suggestions)).toContain("Retry");
      expect(JSON.stringify(parsed.suggestions)).not.toContain("Malloy file");
   });

   it("keeps Malloy advice for a real query error", async () => {
      // The other half: a bad query throws a raw MalloyError, so homing by
      // class must not send it to the internal branch.
      const handler = captureHandler(
         storeWhoseQueryThrows(new MalloyError("unexpected '@'", [])),
      );
      const parsed = parse(await handler(args));
      expect(parsed.error).not.toContain("unexpected internal error");
      expect(JSON.stringify(parsed.suggestions)).toContain("Malloy");
   });

   it("returns only the restricted cause, with the model-file loop, on a restricted rejection", async () => {
      // One forbidden construct cascades into not-defined noise; the payload
      // must carry the cause alone and route the caller to a model file, not
      // to the generic syntax advice (QA field notes F5).
      const restricted = new MalloyError(
         "`duckdb.sql(...)` cannot be used in a restricted query\n'x' is not defined",
         [],
      );
      (restricted as MalloyError & { problems: unknown }).problems = [
         {
            severity: "error",
            code: "restricted-construct-forbidden",
            message: "`duckdb.sql(...)` cannot be used in a restricted query",
         },
         {
            severity: "error",
            code: "not-found",
            message: "'x' is not defined",
         },
      ];
      const handler = captureHandler(storeWhoseQueryThrows(restricted));
      const parsed = parse(await handler(args));
      expect(parsed.error).toContain("cannot be used in a restricted query");
      expect(parsed.error).not.toContain("'x' is not defined");
      expect(JSON.stringify(parsed.suggestions)).toContain("model file");
      expect(JSON.stringify(parsed.suggestions)).toContain("reload_package");
      expect(JSON.stringify(parsed.suggestions)).not.toContain(
         "Verify the structure and syntax",
      );
   });

   it("keeps the reload hint on an undefined name", async () => {
      const handler = captureHandler(
         storeWhoseQueryThrows(
            new MalloyError("Reference to undefined object 'orders'", []),
         ),
      );
      const parsed = parse(await handler(args));
      expect(JSON.stringify(parsed.suggestions)).toContain("reload_package");
   });

   it("does not tell a timed-out query to try again later", async () => {
      // Retrying an identical too-slow query fails the same way. The class
      // exists to be distinguishable from the retryable 503, so the one thing
      // it must not say is the internal branch's "try the request again later".
      const handler = captureHandler(
         storeWhoseQueryThrows(
            new QueryTimeoutError("Query exceeded PUBLISHER_QUERY_TIMEOUT_MS"),
         ),
      );
      const parsed = parse(await handler(args));
      expect(JSON.stringify(parsed.suggestions)).toContain("not transient");
      expect(JSON.stringify(parsed.suggestions)).not.toContain(
         "Try the request again later",
      );
   });

   it("carries reason RESULT_TRUNCATED on BigQuery's short first page, as the REST 502 does", async () => {
      const handler = captureHandler(
         storeWhoseQueryThrows(new ResultTruncatedError(14000, 99000)),
      );
      const result = await handler(args);
      expect(result.isError).toBe(true);
      const parsed = parse(result);
      expect(parsed.reason).toBe("RESULT_TRUNCATED");
      expect(parsed.error).toContain("14000 of the 99000 rows");
   });

   it("reports a query-boundary denial as not-found, not as a server fault", async () => {
      // NotQueryableError is a deliberate 404: a hidden source should look like
      // a missing one. Reporting it as an internal error tells the caller to
      // contact support about a boundary that is working correctly.
      const handler = captureHandler(
         storeWhoseQueryThrows(
            new NotQueryableError('No queryable source "salaries".'),
         ),
      );
      const parsed = parse(await handler(args));
      expect(parsed.error).toContain("Resource not found");
      expect(parsed.error).not.toContain("unexpected internal error");
      // The class exists so a hidden target is indistinguishable from a missing
      // one; echoing the name back would undo that.
      expect(parsed.error).not.toContain("salaries");
   });

   it("passes an off-surface refusal through with its reason, not as a typo", async () => {
      // OffSurfaceError is only built where nothing is gated, and its message
      // is the fix. Collapsing it to "Resource not found ... check the
      // spelling" sends an agent hunting a typo for a name that is real.
      const message =
         'No queryable model "users.malloy". It is not on this package\'s published surface, "index.malloy".';
      const handler = captureHandler(
         storeWhoseQueryThrows(new OffSurfaceError(message)),
      );
      const parsed = parse(await handler(args));
      expect(parsed.error).toBe(message);
      expect(JSON.stringify(parsed.suggestions)).toContain("not a typo");
      expect(JSON.stringify(parsed.suggestions)).not.toContain(
         "spelled correctly",
      );
      // Not a way around the surface. Every agent that hits a curated-out
      // name reads this, and one told to pass the flag would pass it.
      expect(JSON.stringify(parsed.suggestions)).not.toContain(
         "includeHiddenFilesAndSources",
      );
   });

   it("also states the error in a text block", async () => {
      // The structured payload rides in an embedded resource block. A client
      // that renders only text blocks on an isError result shows nothing at
      // all for it, which is how a real diagnostic surfaces to the agent as a
      // bare "Unknown error". Every error must say it in plain text too.
      const handler = captureHandler(
         storeWhoseQueryThrows(new MalloyError("unexpected '@'", [])),
      );
      const result = await handler(args);
      const parsed = parse(result);

      const textBlock = result.content.find((b) => b.type === "text");
      expect(textBlock).toBeDefined();
      expect(textBlock!.text).toContain(parsed.error);
   });
});

describe("execute_query request shape", () => {
   it("refuses ad-hoc text sent with a sourceName, naming it, as REST does", async () => {
      const { store, captured } = storeCapturingMetadata();
      const err = await captureHandler(store)({ ...args, sourceName: "a" })
         .then(() => undefined)
         .catch((e: unknown) => e);
      expect(err).toBeInstanceOf(McpError);
      expect((err as McpError).code).toBe(ErrorCode.InvalidParams);
      expect((err as Error).message).toContain(
         "`sourceName` cannot be sent with `query`",
      );
      expect(captured()).toBeUndefined();
   });

   it("refuses ad-hoc text sent with a queryName with the same rule", async () => {
      const { store } = storeCapturingMetadata();
      const err = await captureHandler(store)({ ...args, queryName: "v" })
         .then(() => undefined)
         .catch((e: unknown) => e);
      expect((err as Error).message).toContain(
         "`queryName` cannot be sent with `query`",
      );
   });
});

describe("execute_query per-query metadata", () => {
   it("resolves the connection's enforced layer, which an agent must not be able to shed", async () => {
      // The reason this path matters: `queryMetadataEnforced` is the property a
      // host is billed or audited by, and MCP is this server's primary agent
      // interface. A tool that omits the metadata input issues every one of its
      // statements without the tenant label, on a connection whose config says
      // it is applied to everything the connection sends.
      const { store, captured } = storeCapturingMetadata({
         warehouse: {
            queryMetadata: { team: "finance" },
            queryMetadataEnforced: { tenant: "acme" },
         },
      });
      const handler = captureHandler(store);
      await handler(args);

      const layers = captured()?.connectionMetadata?.("warehouse");
      expect(layers).toEqual({
         default: { team: "finance" },
         enforced: { tenant: "acme" },
      });
   });

   it("stamps the version that answered, as the REST route does", async () => {
      const { store, captured } = storeCapturingMetadata({}, "2.1.0");
      await captureHandler(store)(args);
      expect(captured()?.version).toBe("2.1.0");
   });

   it("passes the environment and mints a correlation id", async () => {
      // Both arrive through the input object; neither is derivable inside Model.
      const { store, captured } = storeCapturingMetadata();
      const handler = captureHandler(store);
      await handler(args);

      expect(captured()?.environment).toBe("env");
      expect(captured()?.correlationId).toMatch(/^[0-9a-f-]{36}$/);
   });

   it("asks the model for the compact shape, which its envelope is built from", async () => {
      // Left at the default, the byte cap measured the full wrapped result and the
      // string was discarded, so a query could be refused on bytes the agent would
      // never receive: this envelope is built from the compact rows and truncated
      // to MAX_RESULT_CHARS regardless. Reverting the argument breaks nothing else,
      // so this is the only thing holding it.
      const { store, capturedShape } = storeCapturingMetadata();
      const handler = captureHandler(store);
      await handler(args);
      expect(capturedShape()).toBe("compact");
   });

   it("asks for the compact shape on the named-view path too", async () => {
      const { store, capturedShape } = storeCapturingMetadata();
      const handler = captureHandler(store);
      await handler({
         ...args,
         query: undefined,
         sourceName: "orders",
         queryName: "summary",
      });
      expect(capturedShape()).toBe("compact");
   });

   it("returns the id the statements carried, so an agent can find its query", async () => {
      const { store } = storeCapturingMetadata();
      const handler = captureHandler(store);
      const parsed = parse(await handler(args));
      expect(parsed._query_id).toBe("corr-1");
   });

   it("fails open when the connection config cannot be read", async () => {
      // A tag must never be the reason a query fails, so an unresolvable
      // connection costs the layers rather than the statement.
      const { store, captured } = storeCapturingMetadata();
      const handler = captureHandler(store);
      await handler(args);
      expect(captured()?.connectionMetadata?.("missing")).toBeNull();
   });

   it("builds the same input for a named view as for ad-hoc Malloy", async () => {
      // Two call sites, one input: the enforced layer cannot depend on which
      // shape of query the agent happened to send.
      const { store, captured } = storeCapturingMetadata({
         warehouse: { queryMetadataEnforced: { tenant: "acme" } },
      });
      const handler = captureHandler(store);
      await handler({
         environmentName: "env",
         packageName: "pkg",
         modelPath: "m.malloy",
         sourceName: "orders",
         queryName: "by_month",
      });

      expect(captured()?.environment).toBe("env");
      expect(captured()?.connectionMetadata?.("warehouse")).toEqual({
         default: undefined,
         enforced: { tenant: "acme" },
      });
   });
});

describe("execute_query includeHiddenFilesAndSources", () => {
   const calls = [
      args,
      { ...args, query: undefined, sourceName: "orders", queryName: "v" },
   ];

   it("is offered, and passes true through on both call paths, when the config turns it on", async () => {
      for (const call of calls) {
         const { store, capturedPrivileges } = storeCapturingMetadata();
         const { handler, shape } = captureTool(
            store,
            serverRootWith(AUTHORING),
         );
         expect(shape).toHaveProperty("includeHiddenFilesAndSources");
         await handler({ ...call, includeHiddenFilesAndSources: true });
         expect(capturedPrivileges()?.bypassAuthorize).toBe(false);
         expect(capturedPrivileges()?.includeHiddenFilesAndSources).toBe(true);
      }
   });

   it("sends false when the argument is omitted or false", async () => {
      for (const extra of [{}, { includeHiddenFilesAndSources: false }]) {
         const { store, capturedPrivileges } = storeCapturingMetadata();
         const { handler } = captureTool(store, serverRootWith(AUTHORING));
         await handler({ ...args, ...extra });
         expect(capturedPrivileges()?.bypassAuthorize).toBe(false);
         expect(capturedPrivileges()?.includeHiddenFilesAndSources).toBe(false);
      }
   });

   it("is not offered, and true is ignored, unless the config turns it on", async () => {
      // No config file is what every server without the block gets, an
      // eval's included: an agent answering over the curated surface must not
      // be able to leave it. A non-boolean value is warned about and ignored.
      for (const mcp of [
         undefined,
         {},
         { includeHiddenFilesAndSources: false },
         { includeHiddenFilesAndSources: "true" },
         "on",
      ]) {
         for (const call of calls) {
            const { store, capturedPrivileges } = storeCapturingMetadata();
            const { handler, shape } = captureTool(store, serverRootWith(mcp));
            expect(shape).not.toHaveProperty("includeHiddenFilesAndSources");
            await handler({ ...call, includeHiddenFilesAndSources: true });
            expect(capturedPrivileges()?.includeHiddenFilesAndSources).toBe(
               false,
            );
         }
      }
   });

   it("follows the store's setting and does not read the config itself", async () => {
      // The tool is registered on every MCP request, so it must not re-read
      // publisher.config.json. Each pair below disagrees with its config file.
      for (const [setting, mcp, offered] of [
         [false, AUTHORING, false],
         [true, undefined, true],
      ] as const) {
         const { store } = storeCapturingMetadata();
         const { shape } = captureTool(
            { ...store, mcpIncludeHiddenFilesAndSources: setting },
            serverRootWith(mcp),
         );
         expect("includeHiddenFilesAndSources" in shape).toBe(offered);
      }
   });
});

/**
 * The same cases as tests/component/explore_visibility.component.spec.ts pins for the model, through the
 * real tool handler and a real loaded Package with a root index.malloy.
 */
describe("execute_query includeHiddenFilesAndSources on a real package", () => {
   let tempDir: string;
   let duckdb: { close: () => Promise<void> };
   let handler: Handler;
   let store: Partial<EnvironmentStore>;

   beforeAll(async () => {
      await __setPackageLoadPoolForTests(new PackageLoadPool(1));
      tempDir = fs.mkdtempSync(path.join(os.tmpdir(), "publisher-mcp-hidden-"));
      fs.writeFileSync(
         path.join(tempDir, "publisher.json"),
         JSON.stringify({ name: "pkg", description: "test package" }),
      );
      fs.writeFileSync(
         path.join(tempDir, "base.malloy"),
         `source: base_source is duckdb.sql("select 1 as id")`,
      );
      fs.writeFileSync(
         path.join(tempDir, "locked.malloy"),
         `#(authorize) false
source: locked is duckdb.sql("select 1 as id")`,
      );
      fs.writeFileSync(
         path.join(tempDir, "index.malloy"),
         `import "base.malloy"
source: helper is duckdb.sql("select 1 as id")
source: customers is duckdb.sql("select 1 as id")
export { customers }`,
      );

      const { MalloyConfig, FixedConnectionMap } = await import(
         "@malloydata/malloy"
      );
      const { DuckDBConnection } = await import("@malloydata/db-duckdb");
      const connection = new DuckDBConnection("duckdb", ":memory:");
      duckdb = connection;
      const malloyConfig = new MalloyConfig({ connections: {} });
      malloyConfig.wrapConnections(
         () =>
            new FixedConnectionMap(new Map([["duckdb", connection]]), "duckdb"),
      );
      const pkg = await Package.create("env", "pkg", tempDir, malloyConfig);
      store = {
         getEnvironment: async () =>
            ({
               assertCanAdmitQuery: () => undefined,
               getApiConnection: () => {
                  throw new Error("no connection config in this test");
               },
               getPackage: async () => pkg,
            }) as never,
      };
      handler = captureTool(store, serverRootWith(AUTHORING)).handler;
   });

   afterAll(async () => {
      await duckdb?.close();
      await __setPackageLoadPoolForTests(null);
      fs.rmSync(tempDir, { recursive: true, force: true });
   });

   const run = (
      modelPath: string,
      query: string,
      includeHiddenFilesAndSources?: boolean,
   ) =>
      handler({
         environmentName: "env",
         packageName: "pkg",
         modelPath,
         query,
         includeHiddenFilesAndSources,
      });

   it("refuses a hidden file and a hidden source without it, and runs both with it", async () => {
      for (const [modelPath, query] of [
         ["base.malloy", "run: base_source -> { select: * }"],
         ["index.malloy", "run: helper -> { select: * }"],
      ]) {
         const refused = await run(modelPath, query);
         expect(refused.isError).toBe(true);
         expect(parse(refused).error).toContain("published surface");

         const ran = await run(modelPath, query, true);
         expect(ran.isError).not.toBe(true);
         expect(parse(ran).rows).toEqual([{ id: 1 }]);
      }
   });

   it("still refuses an #(authorize) false source with it", async () => {
      const result = await run(
         "locked.malloy",
         "run: locked -> { select: * }",
         true,
      );
      expect(result.isError).toBe(true);
      expect(parse(result).error).toContain(
         'Access denied for source "locked"',
      );
   });

   it("refuses a hidden source even with it, on a server whose config leaves it off", async () => {
      const curated = captureHandler(store);
      const result = await curated({
         environmentName: "env",
         packageName: "pkg",
         modelPath: "index.malloy",
         query: "run: helper -> { select: * }",
         includeHiddenFilesAndSources: true,
      });
      expect(result.isError).toBe(true);
      expect(parse(result).error).toContain("published surface");
   });
});

describe("execute_query on a package with published versions", () => {
   /**
    * A store whose package is the published version `versionId` (undefined:
    * a package with no versions), recording the options each load was asked
    * for.
    */
   function versionedStore(options: {
      versionId?: string;
      refuse?: PackageVersionError;
      queryError?: unknown;
   }): { store: Partial<EnvironmentStore>; asked: () => unknown[] } {
      const asked: unknown[] = [];
      const store: Partial<EnvironmentStore> = {
         getEnvironment: async () =>
            ({
               assertCanAdmitQuery: () => undefined,
               getApiConnection: () => ({}),
               getPackage: async (
                  _name: string,
                  _reload: boolean,
                  loadOptions?: unknown,
               ) => {
                  asked.push(loadOptions);
                  if (options.refuse) throw options.refuse;
                  return {
                     getVersionId: () => options.versionId,
                     getDeclaredQueryMetadata: () => null,
                     getModel: () => ({
                        getType: () => "model",
                        getCompilationError: () => undefined,
                        carriesReportTag: () => false,
                        getModel: async () => ({}),
                        runQuery: async () => {
                           if (options.queryError) throw options.queryError;
                           return {
                              result: { schema: { fields: [] } },
                              compactResult: [{ c: 1 }],
                              rowLimit: 1000,
                              rowLimitSource: "server_default",
                              queryCorrelationId: "corr-1",
                           };
                        },
                     }),
                  };
               },
            }) as never,
      };
      return { store, asked: () => asked };
   }

   it("takes no version: the MCP tools serve latest", () => {
      expect(captureTool({}).shape).not.toHaveProperty("version");
      expect(
         captureTool({}, serverRootWith(AUTHORING)).shape,
      ).not.toHaveProperty("version");
   });

   it("queries the package's latest, naming no version", async () => {
      const { store, asked } = versionedStore({ versionId: "1.2.0" });
      expect((await captureHandler(store)(args)).isError).not.toBe(true);
      expect(
         asked().map(
            (o) => (o as { versionId?: unknown } | undefined)?.versionId,
         ),
      ).toEqual([undefined]);
   });

   it("answers a package with no latest yet with its own message, not an internal error", async () => {
      const { store } = versionedStore({
         refuse: new PackageVersionError(
            "VERSION_NOT_FOUND",
            "Package pkg has no latest version yet; name a version, or make one latest.",
         ),
      });
      const result = await captureHandler(store)(args);
      expect(result.isError).toBe(true);
      const parsed = parse(result);
      expect(parsed.error).toContain("no latest version yet");
      expect(JSON.stringify(parsed.suggestions)).toContain(
         "PUT .../packages/{package}/latest",
      );
   });

   it.each([
      [
         "a published version",
         "1.2.0",
         "Publish the change as a new version",
         "Call reload_package",
      ],
      [
         "a package with no versions",
         undefined,
         "Call reload_package",
         "Publish the change as a new version",
      ],
   ])(
      "points an undefined name on %s at the step that picks a new name up",
      async (_label, versionId, says, never) => {
         const { store } = versionedStore({
            versionId,
            queryError: new MalloyError("'orders_v2' is not defined", []),
         });
         const result = await captureHandler(store)(args);
         expect(result.isError).toBe(true);
         const suggestions = JSON.stringify(parse(result).suggestions);
         expect(suggestions).toContain(says);
         expect(suggestions).not.toContain(never);
      },
   );
});

describe("execute_query cancellation", () => {
   it("aborts the running query when the MCP client cancels the call", async () => {
      let querySignal: AbortSignal | undefined;
      // Settles only when its signal aborts, as a driver does.
      const store = storeWhoseQueryThrows(undefined);
      const getEnvironment = store.getEnvironment!;
      store.getEnvironment = async (...a) => {
         const environment = (await getEnvironment(...a)) as never as {
            getPackage: () => Promise<{ getModel: () => object }>;
         };
         const pkg = await environment.getPackage();
         return {
            ...environment,
            getPackage: async () => ({
               ...pkg,
               getModel: () => ({
                  ...pkg.getModel(),
                  runQuery: (_audit: unknown, request: QueryRequest) =>
                     new Promise((_resolve, reject) => {
                        querySignal = request.abortSignal as AbortSignal;
                        querySignal.addEventListener("abort", () =>
                           reject(new Error("query cancelled")),
                        );
                     }),
               }),
            }),
         } as never;
      };
      const handler = captureHandler(store) as unknown as (
         params: Record<string, unknown>,
         extra: { signal: AbortSignal },
      ) => Promise<{ isError?: boolean }>;
      const client = new AbortController();
      const errors = spyOn(logger, "error");
      try {
         const call = handler(args, { signal: client.signal });
         while (!querySignal) await new Promise((r) => setTimeout(r, 1));
         expect(querySignal.aborted).toBe(false);
         client.abort();
         expect(querySignal.aborted).toBe(true);
         const answer = (await call) as {
            isError?: boolean;
            content?: { text?: string }[];
         };
         expect(answer.isError).toBe(true);
         expect(JSON.stringify(answer.content)).toContain(
            "cancelled before the query finished",
         );
         // A cancel is the client's choice, not a server error.
         expect(errors).not.toHaveBeenCalled();
      } finally {
         errors.mockRestore();
      }
   });
});
