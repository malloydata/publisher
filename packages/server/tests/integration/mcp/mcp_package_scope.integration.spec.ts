// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   cleanupE2ETestEnvironment,
   type McpE2ETestEnvironment,
   setupE2ETestEnvironment,
} from "../../harness/mcp_test_setup";

/**
 * A package URL, /mcp/environments/{environmentName}/packages/{packageName},
 * holds every tool to
 * that one package. The server loads several packages in `examples`; the
 * scoped client is connected to `storefront`, and `html-data-app` is the other
 * package it must not reach. The plain /mcp client still reaches both.
 */
const ENV = "examples";
const PKG = "storefront";
const OTHER = "html-data-app";
const OTHER_MODEL = "subscriptions.malloy";

type Content = Array<{
   type: string;
   text?: string;
   resource?: { text: string };
}>;

/** The JSON payload of a tool answer's resource block. */
function payload(result: unknown): Record<string, unknown> {
   // callTool's result type is a union that includes a shape with no
   // `content`, so take it as unknown and read the field.
   const content = (result as { content?: unknown }).content as Content;
   const block = content.find((c) => c.resource);
   return JSON.parse(block!.resource!.text);
}

// A client branches on the reason, not the message, so the reason is what is
// pinned; the message is only checked to name the package the call asked for.
const PACKAGE_OUT_OF_SCOPE = "PACKAGE_OUT_OF_SCOPE";

function expectRefused(result: unknown, names: string) {
   expect((result as { isError?: boolean }).isError).toBe(true);
   const body = payload(result);
   expect(body.reason).toBe(PACKAGE_OUT_OF_SCOPE);
   expect(body.error).toContain(names);
}

const packageUrl = (serverUrl: string, pkg: string) =>
   `${serverUrl}/mcp/environments/${ENV}/packages/${pkg}`;

async function connect(url: string): Promise<Client> {
   const client = new Client({ name: "package-scope-test", version: "1.0" });
   await client.connect(new StreamableHTTPClientTransport(new URL(url)));
   return client;
}

describe.serial("MCP package URL", () => {
   let env: McpE2ETestEnvironment | null = null;
   let unscoped: Client;
   let scoped: Client;

   beforeAll(async () => {
      env = await setupE2ETestEnvironment();
      unscoped = env.mcpClient;
      scoped = await connect(packageUrl(env.serverUrl, PKG));
   });

   afterAll(async () => {
      await scoped?.close().catch(() => undefined);
      await cleanupE2ETestEnvironment(env);
      env = null;
   });

   it("offers every tool but search_database_schema", async () => {
      const all = (await unscoped.listTools()).tools.map((t) => t.name);
      const held = (await scoped.listTools()).tools.map((t) => t.name);
      expect(all).toContain("search_database_schema");
      expect(held).toEqual(all.filter((n) => n !== "search_database_schema"));
      expect(scoped.getInstructions()).toContain(
         "This connection is to a package URL",
      );
      expect(unscoped.getInstructions()).not.toContain("package URL");
   });

   it("list_packages lists only the URL's package; /mcp lists them all", async () => {
      const held = payload(
         await scoped.callTool({ name: "list_packages", arguments: {} }),
      ) as {
         environments: Array<{ name: string; packages: { name: string }[] }>;
      };
      expect(
         held.environments.map((e) => [e.name, e.packages.map((p) => p.name)]),
      ).toEqual([[ENV, [PKG]]]);

      const all = payload(
         await unscoped.callTool({ name: "list_packages", arguments: {} }),
      ) as {
         environments: Array<{ name: string; packages: { name: string }[] }>;
      };
      const names = all.environments
         .find((e) => e.name === ENV)!
         .packages.map((p) => p.name);
      expect(names).toContain(PKG);
      expect(names).toContain(OTHER);
   });

   it("get_status reports only the URL's package", async () => {
      const status = payload(
         await scoped.callTool({ name: "get_status", arguments: {} }),
      ) as { environments: Array<{ name: string; packages: string[] }> };
      expect(status.environments).toEqual([{ name: ENV, packages: [PKG] }]);
   });

   it("get_context with no scopes answers for the URL's package", async () => {
      // A listing rather than a search: a search right after boot can find
      // the package's index still being built.
      const result = await scoped.callTool({
         name: "get_context",
         arguments: {},
      });
      expect(result.isError).not.toBe(true);
      const sources = payload(result).sources as Array<{
         source_info: { resource_id: { package: string } };
      }>;
      expect(sources.length).toBeGreaterThan(0);
      for (const s of sources) {
         expect(s.source_info.resource_id.package).toBe(PKG);
      }
   });

   it("get_context refuses another package's scope and another environment", async () => {
      const otherScope = await scoped.callTool({
         name: "get_context",
         arguments: { scopes: [{ environment: ENV, package: OTHER }] },
      });
      expectRefused(otherScope, `'${ENV}/${OTHER}'`);

      const otherEnvironment = await scoped.callTool({
         name: "get_context",
         arguments: { environment: "elsewhere" },
      });
      expectRefused(otherEnvironment, "'elsewhere'");

      // The plain endpoint still lists the other package's sources.
      const unscopedOther = await unscoped.callTool({
         name: "get_context",
         arguments: { scopes: [{ environment: ENV, package: OTHER }] },
      });
      expect(unscopedOther.isError).not.toBe(true);
   });

   it("execute_query refuses another package and runs in its own", async () => {
      const args = {
         environmentName: ENV,
         packageName: OTHER,
         modelPath: OTHER_MODEL,
         query: "run: subscriptions -> { aggregate: c is count() }",
      };
      const refused = await scoped.callTool({
         name: "execute_query",
         arguments: args,
      });
      expectRefused(refused, `'${ENV}/${OTHER}'`);

      const unscopedOther = await unscoped.callTool({
         name: "execute_query",
         arguments: args,
      });
      expect(unscopedOther.isError).not.toBe(true);

      const own = await scoped.callTool({
         name: "execute_query",
         arguments: {
            environmentName: ENV,
            packageName: PKG,
            modelPath: "storefront.malloy",
            query: "run: order_items -> { aggregate: c is count() }",
         },
      });
      expect(own.isError).not.toBe(true);
   });

   it("execute_query and get_workflow with the package left out answer for the URL's package", async () => {
      const query = await scoped.callTool({
         name: "execute_query",
         arguments: {
            modelPath: "storefront.malloy",
            query: "run: order_items -> { aggregate: c is count() }",
         },
      });
      expect(query.isError).not.toBe(true);

      const workflows = await scoped.callTool({
         name: "get_workflow",
         arguments: {},
      });
      expect(workflows.isError).not.toBe(true);
   });

   it("compile_model refuses another package", async () => {
      const args = {
         environmentName: ENV,
         packageName: OTHER,
         modelPath: OTHER_MODEL,
         source: "query: check is subscriptions -> { aggregate: c is count() }",
      };
      const refused = await scoped.callTool({
         name: "compile_model",
         arguments: args,
      });
      expectRefused(refused, `'${ENV}/${OTHER}'`);

      const unscopedOther = await unscoped.callTool({
         name: "compile_model",
         arguments: args,
      });
      expect(unscopedOther.isError).not.toBe(true);
   });

   it("get_skill refuses another package's scope", async () => {
      const refused = await scoped.callTool({
         name: "get_skill",
         arguments: { scopes: [{ environment: ENV, package: OTHER }] },
      });
      expectRefused(refused, `'${ENV}/${OTHER}'`);
   });

   it("a URL naming no served package answers not found, from every tool", async () => {
      const ghost = await connect(packageUrl(env!.serverUrl, "nope"));
      const notFound = `Resource not found: package 'nope' in environment '${ENV}'`;
      try {
         const query = await ghost.callTool({
            name: "execute_query",
            arguments: {
               environmentName: ENV,
               packageName: "nope",
               modelPath: "storefront.malloy",
               query: "run: order_items -> { aggregate: c is count() }",
            },
         });
         expect(query.isError).toBe(true);
         expect(payload(query).error).toBe(notFound);

         for (const name of ["list_packages", "get_status"]) {
            const result = await ghost.callTool({ name, arguments: {} });
            expect(result.isError).toBe(true);
            expect(payload(result).error).toBe(notFound);
         }
      } finally {
         await ghost.close().catch(() => undefined);
      }
   });
});
