// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { initializeMcpServer } from "./server";
import { McpServer } from "@modelcontextprotocol/server";
import { z } from "zod/v3";
import {
   holdToPackage,
   PACKAGE_OUT_OF_SCOPE,
   PACKAGE_URL_PATH,
   RULE_FIELDS,
   TOOL_SCOPE_RULES,
} from "./package_scope";
import { registerTool } from "./register_tool";
import { InvalidArgumentError } from "../errors";
import { mcpServicesFor } from "../test_helpers/mcp_services";

async function listTools(scope?: Parameters<typeof initializeMcpServer>[1]) {
   const server = initializeMcpServer(mcpServicesFor({}), scope);
   const [clientTransport, serverTransport] =
      InMemoryTransport.createLinkedPair();
   await server.connect(serverTransport);
   const client = new Client({ name: "package-scope", version: "0.0.0" });
   await client.connect(clientTransport);
   const { tools } = await client.listTools();
   await client.close();
   return tools;
}

async function toolNames(
   scope?: Parameters<typeof initializeMcpServer>[1],
): Promise<string[]> {
   return (await listTools(scope)).map((t) => t.name).sort();
}

describe("package URL tool rules", () => {
   // A tool with no rule is not offered on a package URL. This fails first, so
   // whoever adds a tool decides how it is held to one package.
   it("gives every tool /mcp registers a rule", async () => {
      expect(await toolNames()).toEqual(Object.keys(TOOL_SCOPE_RULES).sort());
   });

   it("offers every tool but the hidden ones on a package URL", async () => {
      const held = await toolNames({ environment: "e", package: "p" });
      expect(held).toEqual(
         Object.entries(TOOL_SCOPE_RULES)
            .filter(([, rule]) => rule !== "hidden")
            .map(([name]) => name)
            .sort(),
      );
   });

   it("tells the agent the rule in each held tool's description", async () => {
      const plain = await listTools();
      const held = await listTools({ environment: "e", package: "p" });
      const description = (tools: typeof plain, name: string) =>
         tools.find((t) => t.name === name)?.description;
      expect(description(held, "execute_query")).toBe(
         `${description(plain, "execute_query")}\n\nOn a package URL (${PACKAGE_URL_PATH}), environmentName and packageName left out mean that package, and a call naming another is refused.`,
      );
      expect(description(held, "list_packages")).toEndWith(
         "it lists only that package. Before its first load ends the list can be empty; get_status says whether it is loading.",
      );
      expect(description(held, "search_malloy_docs")).toBe(
         description(plain, "search_malloy_docs"),
      );
   });

   // A rule reads its fields by name. A tool that names its package some
   // other way (a `resourceId`, say) would pass its rule unchecked, so each
   // held tool's schema must carry the fields its rule reads.
   it("gives each held tool's input schema the fields its rule reads", async () => {
      const tools = await listTools();
      for (const [name, rule] of Object.entries(TOOL_SCOPE_RULES)) {
         if (rule !== "names" && rule !== "scopes" && rule !== "get_context")
            continue;
         const properties = Object.keys(
            tools.find((t) => t.name === name)?.inputSchema.properties ?? {},
         );
         for (const field of RULE_FIELDS[rule]) {
            expect(`${name}: ${properties.includes(field)}`).toBe(
               `${name}: true`,
            );
         }
      }
   });

   // The SDK validates a call against the schema before the hold runs, so a
   // field the hold fills must not be required on a package URL, or "left out
   // means the URL's package" never happens. This reads each tool's real schema.
   it("lets every held tool leave out the fields its rule fills", async () => {
      const held = await listTools({ environment: "e", package: "p" });
      for (const [name, rule] of Object.entries(TOOL_SCOPE_RULES)) {
         if (rule !== "names" && rule !== "scopes" && rule !== "get_context")
            continue;
         const required =
            held.find((t) => t.name === name)?.inputSchema.required ?? [];
         for (const field of RULE_FIELDS[rule]) {
            expect(
               `${name}.${field} required: ${required.includes(field)}`,
            ).toBe(`${name}.${field} required: false`);
         }
      }
      const plain = await listTools();
      expect(
         plain.find((t) => t.name === "execute_query")?.inputSchema.required,
      ).toContain("packageName");
   });

   it("refuses to register a held tool that bypasses registerTool", () => {
      const server = new McpServer({ name: "t", version: "0" });
      holdToPackage(server, { environment: "e", package: "p" });
      expect(() =>
         server.registerTool(
            "execute_query",
            { description: "d", inputSchema: {} },
            async () => ({ content: [] }),
         ),
      ).toThrow(/was not registered through registerTool/);
   });
});

describe("package URL holding", () => {
   async function heldClient(names: string[]) {
      const server = new McpServer({ name: "t", version: "0" });
      const refusals: string[] = [];
      holdToPackage(
         server,
         { environment: "e", package: "p" },
         {
            onRefusal: async (tool) => {
               refusals.push(tool);
            },
         },
      );
      const calls: Record<string, unknown>[] = [];
      for (const name of names) {
         registerTool(
            server,
            name,
            "d",
            {
               environmentName: z.string().optional(),
               packageName: z.string().optional(),
               scopes: z
                  .array(
                     z.object({ environment: z.string(), package: z.string() }),
                  )
                  .optional(),
               environment: z.string().optional(),
            },
            async (args) => {
               calls.push(args);
               return { isError: false, content: [] };
            },
         );
      }
      const [clientTransport, serverTransport] =
         InMemoryTransport.createLinkedPair();
      await server.connect(serverTransport);
      const client = new Client({ name: "hold", version: "0.0.0" });
      await client.connect(clientTransport);
      return { client, calls, refusals };
   }

   const payloadOf = (result: unknown) =>
      JSON.parse(
         (result as { content: Array<{ resource?: { text: string } }> })
            .content[0]!.resource!.text,
      );

   it("refuses another package with a closed reason, and tells onRefusal", async () => {
      const { client, calls, refusals } = await heldClient(["execute_query"]);
      const result = await client.callTool({
         name: "execute_query",
         arguments: { environmentName: "e", packageName: "other" },
      });
      expect(result.isError).toBe(true);
      expect(payloadOf(result).reason).toBe(PACKAGE_OUT_OF_SCOPE);
      expect(calls).toEqual([]);
      expect(refusals).toEqual(["execute_query"]);
      await client.close();
   });

   it("fills an omitted package the same way for names, scopes and get_context", async () => {
      const { client, calls } = await heldClient([
         "execute_query",
         "get_skill",
         "get_context",
      ]);
      for (const name of ["execute_query", "get_skill", "get_context"]) {
         await client.callTool({ name, arguments: {} });
      }
      expect(calls).toEqual([
         { environmentName: "e", packageName: "p" },
         { scopes: [{ environment: "e", package: "p" }] },
         { scopes: [{ environment: "e", package: "p" }] },
      ]);
      await client.close();
   });

   it("refuses get_context naming another environment", async () => {
      const { client, calls } = await heldClient(["get_context"]);
      const result = await client.callTool({
         name: "get_context",
         arguments: { environment: "other" },
      });
      expect(result.isError).toBe(true);
      expect(payloadOf(result).reason).toBe(PACKAGE_OUT_OF_SCOPE);
      expect(calls).toEqual([]);
      await client.close();
   });
});

describe("package URL refusal records", () => {
   it("records a refused execute_query through recordRefusal, naming the package it asked for", async () => {
      const services = mcpServicesFor({});
      const recorded: Array<{ command: unknown; error: Error }> = [];
      services.queryUseCase.recordRefusal = async (command, error) => {
         recorded.push({ command, error });
      };
      const server = initializeMcpServer(services, {
         environment: "e",
         package: "p",
      });
      const [clientTransport, serverTransport] =
         InMemoryTransport.createLinkedPair();
      await server.connect(serverTransport);
      const client = new Client({ name: "record", version: "0.0.0" });
      await client.connect(clientTransport);
      const result = await client.callTool({
         name: "execute_query",
         arguments: {
            environmentName: "e",
            packageName: "other",
            modelPath: "m.malloy",
            query: "run: t -> { aggregate: c is count() }",
         },
      });
      await client.close();
      expect(result.isError).toBe(true);
      expect(recorded).toHaveLength(1);
      expect(recorded[0]!.command).toMatchObject({
         environmentName: "e",
         packageName: "other",
         modelPath: "m.malloy",
         query: "run: t -> { aggregate: c is count() }",
      });
      expect(recorded[0]!.error).toBeInstanceOf(InvalidArgumentError);
   });

   it("records an execute_query whose timeoutMs is over the cap", async () => {
      const services = mcpServicesFor({});
      const recorded: Array<{ command: unknown; error: Error }> = [];
      services.queryUseCase.recordRefusal = async (command, error) => {
         recorded.push({ command, error });
      };
      const server = initializeMcpServer(services, {
         environment: "e",
         package: "p",
      });
      const [clientTransport, serverTransport] =
         InMemoryTransport.createLinkedPair();
      await server.connect(serverTransport);
      const client = new Client({ name: "record", version: "0.0.0" });
      await client.connect(clientTransport);
      const result = await client
         .callTool({
            name: "execute_query",
            arguments: {
               environmentName: "e",
               packageName: "p",
               modelPath: "m.malloy",
               query: "run: t -> { aggregate: c is count() }",
               // Over the default cap (query.timeoutMs, 300 s).
               timeoutMs: 400_000,
            },
         })
         .catch((e: Error) => ({ isError: true, error: e }));
      await client.close();
      expect(result.isError).toBe(true);
      expect(recorded).toHaveLength(1);
      expect(recorded[0]!.command).toMatchObject({ packageName: "p" });
      expect(recorded[0]!.error).toBeInstanceOf(InvalidArgumentError);
   });
});
