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
 * A package URL, /mcp/package/{environment}/{package}, holds every tool to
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

const SCOPED_TO = `This MCP URL is scoped to package '${ENV}/${PKG}'`;

const OTHER_NAMES_REFUSAL = `${SCOPED_TO}, but the call names '${ENV}/${OTHER}'. Fix: pass environmentName='${ENV}' and packageName='${PKG}', or connect to a URL for the other package.`;

const OTHER_SCOPES_REFUSAL = `${SCOPED_TO}, so every scope must have environment '${ENV}' and package '${PKG}'. Got '${ENV}/${OTHER}'. Fix: drop those scopes, or connect to a URL for the other package.`;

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
      scoped = await connect(`${env.serverUrl}/mcp/package/${ENV}/${PKG}`);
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
      expect(otherScope.isError).toBe(true);
      expect(payload(otherScope).error).toBe(OTHER_SCOPES_REFUSAL);

      const otherEnvironment = await scoped.callTool({
         name: "get_context",
         arguments: { environment: "elsewhere" },
      });
      expect(otherEnvironment.isError).toBe(true);
      expect(payload(otherEnvironment).error).toBe(
         `${SCOPED_TO}, so \`environment\` must be '${ENV}'. Got 'elsewhere'. Fix: leave \`environment\` out.`,
      );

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
      expect(refused.isError).toBe(true);
      expect(payload(refused).error).toBe(OTHER_NAMES_REFUSAL);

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
      expect(refused.isError).toBe(true);
      expect(payload(refused).error).toBe(OTHER_NAMES_REFUSAL);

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
      expect(refused.isError).toBe(true);
      expect(payload(refused).error).toBe(OTHER_SCOPES_REFUSAL);
   });

   it("a URL naming no served package answers each call with the tool's own error", async () => {
      const ghost = await connect(`${env!.serverUrl}/mcp/package/${ENV}/nope`);
      try {
         const result = await ghost.callTool({
            name: "execute_query",
            arguments: {
               environmentName: ENV,
               packageName: "nope",
               modelPath: "storefront.malloy",
               query: "run: order_items -> { aggregate: c is count() }",
            },
         });
         expect(result.isError).toBe(true);
         expect(payload(result).error).toBe(
            `Resource not found: package 'nope' in environment '${ENV}'`,
         );
      } finally {
         await ghost.close().catch(() => undefined);
      }
   });
});
