// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { beforeAll, describe, expect, it } from "bun:test";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { initializeMcpServer } from "./server";
import { compareText } from "../compare_text";
import { BUNDLED_CATALOG } from "../service/skills/package_skills";
import {
   RELOAD_FAILURE_IS_SAFE,
   RELOAD_NEEDS_WATCH_MODE,
} from "./tools/reload_package_tool";
import { INSTALL_RULE } from "./tools/skill_reply";
import packageJson from "../../package.json";
import { mcpServicesFor } from "../test_helpers/mcp_services";
import { EnvironmentNotFoundError } from "../errors";

/**
 * End-to-end coverage of the unified MCP server over the real MCP protocol,
 * using the SDK's in-memory transport (no HTTP, no network, no DuckDB).
 * Exercises tool registration (including the agent retrieval tools that now
 * live on the same server), the dual-channel skill prompts, a real tool call
 * (searchDocs over the bundled index), and the getContext error path.
 */
describe("MCP server over the MCP protocol (in-memory)", () => {
   let client: Client;

   beforeAll(async () => {
      // searchDocs does not touch the store, and the tools' error paths only
      // need getEnvironment to reject. The one exception is `compiles-badly`,
      // which resolves to a compileSource returning an error diagnostic: that
      // is compile_model's own isError path (a bad Malloy snippet rather than
      // a thrown error), and it is only reachable with an environment that
      // exists.
      const stubStore = {
         getEnvironment: async (name: string) => {
            if (name === "compiles-badly") {
               return {
                  compileSource: async () => ({
                     problems: [
                        {
                           severity: "error",
                           message: "'nope' is not defined",
                           code: "field-not-found",
                           at: {
                              range: {
                                 start: { line: 2, character: 3 },
                                 end: { line: 2, character: 7 },
                              },
                           },
                        },
                     ],
                  }),
               };
            }
            throw new EnvironmentNotFoundError(
               `Environment not found: ${name}`,
            );
         },
      };

      const server = initializeMcpServer(mcpServicesFor(stubStore));
      const [clientTransport, serverTransport] =
         InMemoryTransport.createLinkedPair();
      await server.connect(serverTransport);
      client = new Client({ name: "mcp-protocol-test", version: "0.0.0" });
      await client.connect(clientTransport);
   });

   it("exposes the agent retrieval tools alongside the core tools", async () => {
      const { tools } = await client.listTools();
      const names = new Set(tools.map((t) => t.name));
      expect(names.has("get_context")).toBe(true);
      expect(names.has("search_malloy_docs")).toBe(true);
      expect(names.has("execute_query")).toBe(true);
      expect(names.has("compile_model")).toBe(true);
      expect(names.has("reload_package")).toBe(true);
      expect(names.has("search_database_schema")).toBe(true);
      expect(names.has("get_status")).toBe(true);
      // The retrieval tool and the catalog that supplies its scopes.
      expect(names.has("get_context")).toBe(true);
      expect(names.has("list_packages")).toBe(true);
      // Guides, including the ones a package ships about itself. Registered as
      // a tool rather than more prompts because a package's set is per-package
      // and changes on reload; see registerGetSkillTool.
      expect(names.has("get_skill")).toBe(true);
      expect(names.has("get_workflow")).toBe(true);
      expect(names.has("get_skill_set")).toBe(true);
      expect(names.has("get_agent")).toBe(false);
   });

   it("puts the install rule right after the opening paragraph of both tools that serve a SKILL.md as written", async () => {
      // A client that cuts a description cuts its tail first, and the rule is what protects an installing user.
      const { tools } = await client.listTools();
      for (const name of ["get_workflow", "get_skill_set"]) {
         const description =
            tools.find((t) => t.name === name)?.description ?? "";
         expect(description.split("\n\n")[1]).toBe(INSTALL_RULE);
      }
   });

   /**
    * Tool descriptions are truncated by some clients. `get_context`'s was
    * observed arriving cut off mid-sentence at 2271 characters, and what a tail
    * cut removes is whatever the description put last.
    *
    * Two defenses, and the ordering one matters more. No single number is
    * portable, since the cap belongs to the client and is not published; this
    * budget only stops silent regrowth past the one length we have watched fail.
    * The real rule is that contract rules come BEFORE the reference material, so
    * a cut costs an agent the worked example rather than the invariants it
    * cannot self-correct without. See docs/agent-skills/tool-description-template.md.
    */
   it("keeps every tool description under the truncation budget", async () => {
      // Raised from 2000 once get_context's contract outgrew it, after
      // restructuring rather than extending the description. 2150 still sits
      // ~120 chars below 2271, the only length ever observed truncating, so
      // the margin is smaller but not gone. Raise it again only after the
      // same exercise: cut reference material first, and keep the contract
      // rules ahead of it (see the ordering test below, which is the defense
      // that actually matters).
      const BUDGET = 2150;
      const { tools } = await client.listTools();
      const oversized = tools
         .filter((t) => (t.description ?? "").length > BUDGET)
         .map((t) => `${t.name} (${t.description?.length})`);
      expect(oversized).toEqual([]);
   });

   it("puts contract rules ahead of the reference sections", async () => {
      // The section a tail-truncating client drops must never be the invariants.
      const { tools } = await client.listTools();
      for (const tool of tools) {
         const description = tool.description ?? "";
         const contract = description.indexOf("## Contract rules");
         if (contract === -1) continue;
         for (const later of ["## Response", "## Worked example"]) {
            const index = description.indexOf(later);
            if (index !== -1) {
               expect(contract).toBeLessThan(index);
            }
         }
      }
   });

   it("states the getContext response contract the payload actually ships", async () => {
      // Fields have shipped before the description explained them, which is
      // the expensive half: an agent cannot act on `sources` or on an empty
      // `joins` list it was never told about. Pin the contract terms to the
      // description so a new response field cannot land silently.
      const { tools } = await client.listTools();
      const description =
         tools.find((t) => t.name === "get_context")?.description ?? "";
      // snake_case throughout since the response converged on the hosted
      // retrieval API's shape: one shape, one parser, one mental model across
      // a local server and a hosted one.
      for (const term of [
         "entity_type",
         "sources",
         "source_info",
         "resource_id",
         "entities",
         "joins",
         "sourceName",
         "relationship",
         // The dotted path is the only way to reach a joined field, and the
         // response is the only place it exists.
         "join_path",
         // Where a join leads, so an agent can take the next hop (#1100).
         "target_source",
         "aliases",
         // Opt-in, and the description is where a caller learns it exists at
         // all -- an expression is the one fact a #(doc) cannot be trusted to
         // restate, so a caller that never hears of the flag cannot ask.
         "include_code",
         // The hand-off. The response renames these into resource_id, so
         // without the mapping an agent holding a card cannot reach
         // executeQuery; the sentence that said so was once dropped while
         // the fields were being renamed, and nothing caught it.
         "execute_query",
         // The LLM steps. An empty answer can be the judge picking nothing,
         // the order is the ranking (no score is sent), the ranking reads
         // the user's question, and a long answer pages; an agent told none
         // of this reads an empty or short answer as "the data is not
         // there". (A failed judge no longer fails the call: a warning says
         // so.)
         "matched_targets",
         "the order is the ranking",
         // How to write targets: a list in one search_text finds few of
         // its items, a named value rides on its field's dimension target,
         // and source targets share one ranked list.
         "One field or concept per target",
         "searched as one phrase",
         "example_values on its field's dimension target",
         "At most one source target per call",
         "user_prompt",
         "35,000",
         "unresolved_targets",
         "clusters",
         "ranking",
         "total_available",
         "retrieval_reason",
         "warnings",
         "data_type",
         "one_line_summary",
         // The two an agent cannot recover from a failed query: a gated
         // source denies rather than erroring usefully, and a given it
         // never supplies silently takes the model's default.
         "givens",
         "authorize",
         // A REQUIRED #(filter) the caller cannot see is a query that fails
         // on use, so it is pinned for the same reason givens is.
         "filter_params",
         // Not agent-actionable — an agent writes Malloy from name and
         // sourceName, never from a composite key — but pinned on the same
         // rule anyway, since a harness that cannot identify an entity
         // cannot score retrieval at all.
         "entity_id",
         // Value search: without these an agent never learns that a typed
         // value can be resolved to the stored string, or where it arrives.
         "dimensional_value",
         "values[]",
      ]) {
         expect(description).toContain(term);
      }
   });

   it("exposes one prompt per bundled skill, and none for a file of a skill", async () => {
      const { prompts } = await client.listPrompts();
      expect(prompts.map((p) => p.name).sort()).toEqual(
         BUNDLED_CATALOG.map((s) => s.name).sort(),
      );
      expect(prompts.some((p) => p.name === "malloy-analysis")).toBe(true);
      expect(prompts.some((p) => p.name.includes("/"))).toBe(false);
   });

   it("reads a bundled skill's SKILL.md and another of its files by path through get_skill", async () => {
      const skill = BUNDLED_CATALOG.find(
         (s) => Object.keys(s.bodies).length > 1,
      )!;
      const res = await client.callTool({
         name: "get_skill",
         arguments: { skill_name: skill.name },
      });
      const out = JSON.parse(
         (res.content as Array<{ resource: { text: string } }>)[0]!.resource
            .text,
      );
      expect(out.skill.content).toBe(skill.bodies["SKILL.md"]!);
      expect(out.skill.relative_filepath).toBe("SKILL.md");
      expect(out.skill.frontmatter).toEqual(skill.frontmatter);
      expect(
         out.skill.files.map(
            (f: { relative_filepath: string }) => f.relative_filepath,
         ),
      ).toContain("SKILL.md");
      const other = Object.keys(skill.bodies).find((p) => p !== "SKILL.md");
      expect(other).toBeDefined();
      const file = await client.callTool({
         name: "get_skill",
         arguments: { skill_name: skill.name, path: other },
      });
      const read = JSON.parse(
         (file.content as Array<{ resource: { text: string } }>)[0]!.resource
            .text,
      );
      expect(read.skill).toEqual({
         name: skill.name,
         relative_filepath: other,
         content: skill.bodies[other!]!,
         origin: "bundled",
      });
   });

   it("names the real release in the initialize handshake", () => {
      // This was a hard-coded "0.0.1", so a trace could not name its build.
      expect(client.getServerVersion()?.version).toBe(packageJson.version);
   });

   it("delivers orientation instructions to the connecting client", () => {
      const instructions = client.getInstructions();
      expect(instructions).toBeDefined();
      expect(instructions).toContain("get_context");
      // Pin the shared fragment, not just that instructions exist. The whole
      // point of exporting it is that this surface and the tool description
      // cannot drift, and they have drifted twice. Without this, deleting the
      // interpolation leaves the suite green and the drift comes back.
      expect(instructions).toContain(RELOAD_FAILURE_IS_SAFE);
      // And which packages a reload reads: only a watched one, so an agent
      // editing a published version is told up front that it needs a new one.
      expect(instructions).toContain(RELOAD_NEEDS_WATCH_MODE);
      // The two working rules that keep an agent from trusting a stale or
      // silently empty model (see F1/F7 in the QA field notes): reload after
      // every edit, and never read an empty getContext as an empty package.
      expect(instructions).toContain(
         "In a watched environment, after every model edit, call reload_package before querying",
      );
      expect(instructions).toContain("get_status");
      // A guide's relative paths have one reader.
      expect(instructions).toContain("get_skill(skill_name, path)");
      // Workflows and skill sets are an explicit user choice, so nothing pre-authorization names them.
      expect(instructions).not.toContain("workflow_name");
      expect(instructions).not.toContain("get_workflow");
      expect(instructions).not.toContain("get_skill_set");
   });

   it("orients a client to the sequence the schemas actually accept", async () => {
      // The tool DESCRIPTION is pinned against the response shape above; the
      // orientation string had no equivalent, and that asymmetry is how it
      // once kept teaching a flow the schema rejected. An agent reads this
      // string in the initialize response, before it can check anything
      // against it, so a wrong flow here fails its first call.
      const instructions = client.getInstructions() ?? "";
      const { tools } = await client.listTools();
      const required = (tools.find((t) => t.name === "get_context")?.inputSchema
         ?.required ?? []) as string[];

      // Read off the REGISTERED schema rather than restated here: a parameter
      // that becomes required fails this test until the orientation names it.
      for (const parameter of required) {
         expect(instructions).toContain(parameter);
      }
      // A call with no arguments lists the environments, so the orientation
      // must start there, and must not call it an error.
      expect(required).toEqual([]);
      expect(instructions).toContain(
         "Start with get_context. Called with no arguments it lists the environments",
      );
      expect(instructions).not.toContain("validation error");
      // A search still names exactly one package.
      expect(instructions).toContain(
         "scopes naming exactly one environment and package",
      );
   });

   it("search_malloy_docs returns relevant docs over the protocol", async () => {
      const res = await client.callTool({
         name: "search_malloy_docs",
         arguments: { query: "window functions" },
      });
      const content = res.content as Array<{ resource?: { text?: string } }>;
      const results = JSON.parse(
         content?.[0]?.resource?.text ?? "[]",
      ) as Array<{
         url: string;
      }>;
      expect(results.length).toBeGreaterThan(0);
      expect(results[0].url.length).toBeGreaterThan(0);
   });

   /**
    * Assert the tool's OWN error payload, not just isError. The SDK sets
    * isError for any uncaught throw, so `expect(res.isError).toBe(true)` passes
    * even with the tool's catch deleted entirely. Only these tools emit a
    * resource block carrying structured JSON; a raw throw yields the SDK's text
    * content instead, so this shape is what actually pins the catch.
    */
   function expectToolErrorPayload(result: unknown): {
      error: string;
      suggestions: string[];
   } {
      const res = result as {
         isError?: boolean;
         content?: Array<{
            type?: string;
            text?: string;
            resource?: { text?: string; mimeType?: string };
         }>;
      };
      expect(res.isError).toBe(true);
      expect(res.content?.[0]?.type).toBe("resource");
      expect(res.content?.[0]?.resource?.mimeType).toBe("application/json");
      const payload = JSON.parse(res.content?.[0]?.resource?.text ?? "{}");
      expect(typeof payload.error).toBe("string");
      expect(Array.isArray(payload.suggestions)).toBe(true);

      // The structured payload alone is invisible to a client that renders
      // only text blocks on an error, which is how a real diagnostic ends up
      // reported as a bare "Unknown error". Every error must also say it in
      // plain text.
      const textBlock = res.content?.find((b) => b.type === "text");
      expect(textBlock?.text).toContain(payload.error);

      return payload;
   }

   it("get_context returns its own error payload over the protocol", async () => {
      const res = await client.callTool({
         name: "get_context",
         arguments: {
            search_targets: [{ target_type: "measure", search_text: "x" }],
            scopes: [{ environment: "nope", package: "nope" }],
         },
      });
      expect(expectToolErrorPayload(res).error).toContain("nope");
      // get_context answers with `sources`, so an error keeps that key rather
      // than making callers branch on success before they can read it.
      const payload = JSON.parse(
         (res.content as Array<{ resource?: { text?: string } }>)[0]?.resource
            ?.text ?? "{}",
      );
      expect(payload.sources).toEqual([]);
   });

   it("compile_model returns its own error payload over the protocol", async () => {
      const res = await client.callTool({
         name: "compile_model",
         arguments: {
            environmentName: "nope",
            packageName: "nope",
            modelPath: "x.malloy",
            source: "run: x -> { aggregate: c is count() }",
         },
      });
      expect(expectToolErrorPayload(res).error).toContain("nope");
   });

   it("compile_model states a compile diagnostic in text over the protocol", async () => {
      // The diagnostics path keeps its {status, diagnostics} payload rather
      // than the {error, suggestions} of the thrown-error path, so it cannot go
      // through expectToolErrorPayload. What it shares is the invariant that
      // matters: an isError result is never resource-only. Asserted over the
      // real transport because a client that renders only text is exactly the
      // one this was invisible to.
      const res = await client.callTool({
         name: "compile_model",
         arguments: {
            environmentName: "compiles-badly",
            packageName: "p",
            modelPath: "m.malloy",
            source: "run: nope -> { aggregate: c is count() }",
         },
      });
      const content = res.content as Array<{
         type?: string;
         text?: string;
         resource?: { text?: string; mimeType?: string };
      }>;
      expect(res.isError).toBe(true);
      expect(content[0]?.type).toBe("resource");
      expect(content[0]?.resource?.mimeType).toBe("application/json");
      expect(JSON.parse(content[0]?.resource?.text ?? "{}").status).toBe(
         "error",
      );
      const textBlock = content.find((b) => b.type === "text");
      expect(textBlock?.text).toContain("'nope' is not defined");
      expect(textBlock?.text).toContain("field-not-found");
   });

   it("reload_package returns its own error payload over the protocol", async () => {
      const res = await client.callTool({
         name: "reload_package",
         arguments: { environmentName: "nope", packageName: "nope" },
      });
      expect(expectToolErrorPayload(res).error).toContain("nope");
   });

   it("a skill prompt returns its body", async () => {
      const res = await client.getPrompt({ name: "malloy-analysis" });
      const content = res.messages[0].content as { text?: string };
      expect((content.text ?? "").length).toBeGreaterThan(200);
   });

   it("a skill prompt names the skill's other files and how to read them, and one with none has no pointer", async () => {
      const textOf = async (name: string) =>
         (
            (await client.getPrompt({ name })).messages[0]!.content as {
               text?: string;
            }
         ).text ?? "";
      const withFiles = BUNDLED_CATALOG.find(
         (skill) => Object.keys(skill.bodies).length > 1,
      )!;
      const others = Object.keys(withFiles.bodies)
         .filter((file) => file !== "SKILL.md")
         .sort(compareText);
      const text = await textOf(withFiles.name);
      expect(text).toContain("## Other files over MCP");
      expect(text).toContain(`skill_name \`${withFiles.name}\``);
      expect(text).toContain(`Available: ${others.join(", ")}.`);
      const alone = BUNDLED_CATALOG.find(
         (skill) => Object.keys(skill.bodies).length === 1,
      )!;
      expect(await textOf(alone.name)).not.toContain("Other files over MCP");
   });
});
