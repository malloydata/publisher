// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { createHash } from "node:crypto";
import { mkdtempSync, mkdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import request from "supertest";
import { PackageNotFoundError } from "../errors";
import { createMcpApp } from "../routes/mcp";
import {
   BUNDLED_SKILL_NAMES,
   advertisedSkills,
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
   const description = "Use the library's loan and renewal rules.";
   const guide = `---\nname: loan-rules\ndescription: ${description}\nmetadata:\n  edition: test\n---\nSee [renewals](references/renewals.md).\n`;
   const reference = "# Renewals\nItems can be renewed twice.\n";
   let directory: string;
   let app: ReturnType<typeof createMcpApp>;

   const file = (relative: string, content: string | Buffer) => {
      const filename = join(directory, relative);
      mkdirSync(dirname(filename), { recursive: true });
      writeFileSync(filename, content);
   };

   beforeAll(() => {
      directory = mkdtempSync(join(tmpdir(), "publisher-mcp-skills-"));
      file("skills/default/loan-rules/SKILL.md", guide);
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
      const skills = advertisedSkills(
         adoptWorkflows(directory, workflowsToWire(workflows)),
      );
      app = createMcpApp(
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
   });

   afterAll(() => rmSync(directory, { recursive: true, force: true }));

   function modern(
      url: string,
      method: string,
      params: Record<string, unknown> = {},
   ) {
      const call = request(app).post(url).set({
         Accept: "application/json, text/event-stream",
         "MCP-Protocol-Version": "2026-07-28",
         "Mcp-Method": method,
      });
      if (method === "resources/read" && typeof params.uri === "string") {
         call.set("Mcp-Name", params.uri);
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
      expect(scoped.body.result.capabilities.resources).toBeDefined();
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

   it("still serves get_skill to an older client on the same package URL", async () => {
      const response = await request(app)
         .post(packageUrl)
         .set("Accept", "application/json, text/event-stream")
         .set("MCP-Protocol-Version", "2025-11-25")
         .send({
            jsonrpc: "2.0",
            id: 1,
            method: "tools/call",
            params: {
               name: "get_skill",
               arguments: { skill_name: "loan-rules" },
            },
         })
         .expect(200);
      const result =
         response.type === "application/json"
            ? response.body
            : JSON.parse(
                 response.text
                    .split("\n")
                    .find((line: string) => line.startsWith("data: "))!
                    .slice(6),
              );
      expect(result.result.isError).not.toBe(true);
      expect(
         JSON.parse(result.result.content[0].resource.text).skill.content,
      ).toBe(guide);
   });
});
