// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { mkdtempSync, mkdirSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import request from "supertest";
import { FCJ_MAX_CHARS } from "../constants";
import { PackageNotFoundError } from "../errors";
import { createMcpApp } from "../routes/mcp";
import {
   BUNDLED_SKILL_NAMES,
   advertisedSkills,
   type DefaultSkills,
} from "../service/skills/package_skills";
import {
   adoptWorkflows,
   readPackageWorkflows,
   workflowsToWire,
} from "../service/skills/package_workflows";
import { mcpServicesFor } from "../test_helpers/mcp_services";

describe("package skills over the Publisher MCP endpoint", () => {
   const packageUrl = "/mcp/environments/catalog/packages/library";
   const skillUri = "skill://publisher/catalog/library/loan-rules/SKILL.md";
   const referenceUri =
      "skill://publisher/catalog/library/loan-rules/references/renewals.md";
   const scriptUri =
      "skill://publisher/catalog/library/loan-rules/scripts/example.txt";
   const oldGuide =
      "---\nname: Reading_Rules\ndescription: A reading guide.\n---\n";
   const description = "Use the library's loan and renewal rules.";
   const guide = `---\nname: loan-rules\ndescription: ${description}\nmetadata:\n  edition: test\n---\nSee [renewals](references/renewals.md).\n`;
   const reference = "# Renewals\nItems can be renewed twice.\n";
   let directory: string;
   let app: ReturnType<typeof createMcpApp>;
   let defaults: DefaultSkills;

   function appWithSkills(skills: DefaultSkills) {
      return createMcpApp(
         mcpServicesFor({
            getEnvironment: async () => ({
               getPackage: async (name: string) => {
                  if (name !== "library")
                     throw new PackageNotFoundError("Package not found");
                  return { defaultSkills: () => skills };
               },
            }),
         }),
      );
   }

   const file = (relative: string, content: string | Buffer) => {
      const filename = join(directory, relative);
      mkdirSync(dirname(filename), { recursive: true });
      writeFileSync(filename, content);
   };

   beforeAll(() => {
      directory = mkdtempSync(join(tmpdir(), "publisher-mcp-skills-"));
      file("skills/default/loan-rules/SKILL.md", guide);
      file("skills/default/Reading_Rules/SKILL.md", oldGuide);
      file("skills/default/loan-rules/references/renewals.md", reference);
      file(
         "skills/default/loan-rules/scripts/example.txt",
         "Original example\n",
      );
      file(
         "skills/default/loan-rules/assets/sample.bin",
         Buffer.from([0, 255]),
      );
      file(
         "skills/optional/reshelving/SKILL.md",
         "---\nname: reshelving\ndescription: Put books on shelves.\n---\n",
      );
      for (const name of ["malloy-analysis", "malloy-review"]) {
         file(
            `skills/default/${name}/SKILL.md`,
            `---\nname: ${name}\ndescription: Package guidance.\n---\n`,
         );
      }

      const workflows = readPackageWorkflows(
         directory,
         {
            skillSets: {
               default: {
                  path: "skills/default",
                  overrides: ["malloy-analysis"],
               },
               optional: { path: "skills/optional" },
            },
         },
         BUNDLED_SKILL_NAMES,
      );
      defaults = advertisedSkills(
         adoptWorkflows(directory, workflowsToWire(workflows)),
      );
      app = appWithSkills(defaults);
   });

   afterAll(() => rmSync(directory, { recursive: true, force: true }));

   function modern(
      url: string,
      method: string,
      params: Record<string, unknown> = {},
      target = app,
   ) {
      const call = request(target).post(url).set({
         Accept: "application/json, text/event-stream",
         "MCP-Protocol-Version": "2026-07-28",
         "Mcp-Method": method,
      });
      if (method === "resources/read" && typeof params.uri === "string") {
         call.set("Mcp-Name", params.uri);
      }
      if (method === "tools/call" && typeof params.name === "string") {
         call.set("Mcp-Name", params.name);
      }
      return call.send({
         jsonrpc: "2.0",
         id: 1,
         method,
         params: {
            ...params,
            _meta: {
               "io.modelcontextprotocol/protocolVersion": "2026-07-28",
               "io.modelcontextprotocol/clientInfo": {
                  name: "fixture",
                  version: "1.0.0",
               },
               "io.modelcontextprotocol/clientCapabilities": {},
            },
         },
      });
   }

   it("advertises the extension only at the package URL", async () => {
      const scoped = await modern(packageUrl, "server/discover").expect(200);
      expect(scoped.body.result.capabilities.extensions).toEqual({
         "io.modelcontextprotocol/skills": {},
      });
      for (const capability of ["tools", "prompts", "resources"]) {
         expect(scoped.body.result.capabilities[capability].listChanged).toBe(
            false,
         );
      }
      const unscoped = await modern("/mcp", "server/discover").expect(200);
      expect(
         unscoped.body.result.capabilities.extensions?.[
            "io.modelcontextprotocol/skills"
         ],
      ).toBeUndefined();
   });

   it("lists the package guides in force, then serves exact text by URI", async () => {
      const listing = await modern(packageUrl, "skills/list").expect(200);
      expect(listing.body.result).toMatchObject({
         resultType: "complete",
         cacheScope: "private",
         ttlMs: 0,
      });
      expect(
         listing.body.result.skills.map((skill: { uri: string }) => skill.uri),
      ).toEqual([
         "skill://publisher/catalog/library/malloy-analysis/SKILL.md",
         skillUri,
      ]);
      const { body } = await modern(packageUrl, "skills/get", {
         uri: skillUri,
      }).expect(200);
      const entry = listing.body.result.skills[1];
      expect(body.result.skill).toEqual(entry);
      expect(entry.frontmatter).toEqual({
         name: "loan-rules",
         description,
         metadata: { edition: "test" },
      });
      expect(entry.resources.map((file: { uri: string }) => file.uri)).toEqual([
         skillUri,
         referenceUri,
         scriptUri,
      ]);
      for (const [uri, text] of [
         [skillUri, guide],
         [referenceUri, reference],
      ] as const) {
         const read = await modern(packageUrl, "resources/read", {
            uri,
         }).expect(200);
         expect(read.body.result.contents).toMatchObject([
            { uri, text, mimeType: "text/markdown" },
         ]);
         expect(entry.resources).toContainEqual({
            uri,
            size: Buffer.byteLength(text),
            digest: `sha256:${createHash("sha256").update(text).digest("hex")}`,
         });
      }
   });

   it("leaves guides with older names out of the extension", async () => {
      const uri = skillUri.replace("loan-rules", "Reading_Rules");
      const lookup = await modern(packageUrl, "skills/get", { uri }).expect(
         200,
      );
      expect(lookup.body.error.code).toBe(-32602);
      const read = await modern(packageUrl, "resources/read", { uri }).expect(
         200,
      );
      expect(read.body.error.code).toBe(-32602);
   });

   it("refuses another package's URI, unlisted files and changed files", async () => {
      const wrong = await modern(packageUrl, "skills/get", {
         uri: skillUri.replace("/library/", "/archive/"),
      }).expect(200);
      expect(wrong.body.error.code).toBe(-32602);
      const missing = await modern(
         packageUrl.replace("/library", "/archive"),
         "skills/list",
      ).expect(200);
      expect(missing.body.result.skills).toEqual([]);
      const hidden = await modern(packageUrl, "resources/read", {
         uri: skillUri.replace("SKILL.md", "assets/sample.bin"),
      }).expect(200);
      expect(hidden.body.error.code).toBe(-32602);
      file(
         "skills/default/loan-rules/scripts/example.txt",
         "Changed example\n",
      );
      const changed = await modern(packageUrl, "resources/read", {
         uri: scriptUri,
      }).expect(200);
      expect(changed.body.error.code).toBe(-32602);
   });

   it("counts the MCP result metadata against the tool reply limit", async () => {
      const largeText = "a".repeat(34_600);
      const path = "references/renewals.md";
      const largeReplyApp = appWithSkills({
         ...defaults,
         skills: defaults.skills.map((skill) => ({
            ...skill,
            read: (relative) =>
               skill.name === "loan-rules" && relative === path
                  ? Promise.resolve({ text: largeText })
                  : skill.read(relative),
         })),
      });
      const params = {
         name: "get_skill",
         arguments: { skill_name: "loan-rules", path },
      };
      const legacy = await request(largeReplyApp)
         .post(packageUrl)
         .set("Accept", "application/json, text/event-stream")
         .set("MCP-Protocol-Version", "2025-11-25")
         .send({ jsonrpc: "2.0", id: 1, method: "tools/call", params })
         .expect(200);
      const data = legacy.text
         .split("\n")
         .find((line) => line.startsWith("data: "))!
         .slice(6);
      expect(data).toContain(largeText);
      expect(data.length).toBeLessThanOrEqual(FCJ_MAX_CHARS);

      const current = await modern(
         packageUrl,
         "tools/call",
         params,
         largeReplyApp,
      ).expect(200);
      expect(current.body.result.isError).not.toBe(true);
      const payload = JSON.parse(current.body.result.content[0].resource.text);
      expect(payload.message).toContain("characters");
      expect(current.text.length).toBeLessThanOrEqual(FCJ_MAX_CHARS);
   });

   it("serves tools, prompts, the report panel and get_skill to the v1 HTTP client", async () => {
      const server = createServer(app).listen(0, "127.0.0.1");
      try {
         await once(server, "listening");
         const origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
         for (const path of [packageUrl, "/mcp"]) {
            const client = new Client({ name: "fixture", version: "1.0.0" });
            try {
               await client.connect(
                  new StreamableHTTPClientTransport(new URL(path, origin)),
               );
               const { tools } = await client.listTools();
               expect(tools.map(({ name }) => name)).toContain("execute_query");
               const invalid = await client.callTool({
                  name: "execute_query",
                  arguments: {
                     environmentName: "catalog",
                     packageName: "library",
                  },
               });
               expect(invalid).toMatchObject({
                  isError: true,
                  content: [
                     {
                        text: expect.stringMatching(
                           /^MCP error -32602: Input validation error/,
                        ),
                     },
                  ],
               });
               if (path === packageUrl) {
                  const unavailable = await client.callTool({
                     name: "search_database_schema",
                     arguments: {},
                  });
                  expect(unavailable).toMatchObject({
                     isError: true,
                     content: [
                        {
                           text: "MCP error -32602: Tool search_database_schema not found",
                        },
                     ],
                  });
               }
               expect(
                  tools.find(({ name }) => name === "show_report")?._meta,
               ).toMatchObject({
                  ui: { resourceUri: "ui://publisher/report.html" },
               });
               const { prompts } = await client.listPrompts();
               expect(prompts.map(({ name }) => name)).toContain(
                  "malloy-analysis",
               );
               const { contents } = await client.readResource({
                  uri: "ui://publisher/report.html",
               });
               expect(contents[0]?.mimeType).toBe("text/html;profile=mcp-app");
               for (const [name, text] of [
                  ["loan-rules", guide],
                  ["Reading_Rules", oldGuide],
               ]) {
                  const result = await client.callTool({
                     name: "get_skill",
                     arguments: {
                        skill_name: name,
                        scopes: [
                           { environment: "catalog", package: "library" },
                        ],
                     },
                  });
                  expect(result).toMatchObject({
                     content: [
                        {
                           type: "resource",
                           resource: {
                              text: expect.stringContaining(
                                 JSON.stringify(text),
                              ),
                           },
                        },
                     ],
                  });
               }
            } finally {
               await client.close();
            }
         }
      } finally {
         server.closeAllConnections();
         await new Promise<void>((resolve) => server.close(() => resolve()));
      }
   });
});
