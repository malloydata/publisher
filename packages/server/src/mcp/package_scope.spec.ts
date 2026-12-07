// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { initializeMcpServer } from "./server";
import { TOOL_SCOPE_RULES } from "./package_scope";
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
         `${description(plain, "execute_query")}\n\nOn a package URL (/mcp/package/{environment}/{package}), environmentName and packageName must name that package; a call naming another is refused.`,
      );
      expect(description(held, "list_packages")).toEndWith(
         "it lists only that package.",
      );
      expect(description(held, "search_malloy_docs")).toBe(
         description(plain, "search_malloy_docs"),
      );
   });
});
