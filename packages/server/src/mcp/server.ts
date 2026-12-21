// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { registerRunTestsTool } from "./tools/run_tests_tool";
import {
   McpServer,
   ProtocolError,
   ProtocolErrorCode,
} from "@modelcontextprotocol/server";
import type { McpServices } from "../routes/app_services";

import { registerCompileTool } from "./tools/compile_tool";
import { registerDocsSearchTool } from "./tools/docs_search_tool";
import { registerExecuteQueryTool } from "./tools/execute_query_tool";
import { registerGetContextTool } from "./tools/get_context_tool";
import { registerListPackagesTool } from "./tools/list_packages_tool";
import {
   registerReloadPackageTool,
   RELOAD_FAILURE_IS_SAFE,
   RELOAD_NEEDS_WATCH_MODE,
} from "./tools/reload_package_tool";
import { registerGetSkillSetTool } from "./tools/get_skill_set_tool";
import { registerGetWorkflowTool } from "./tools/get_workflow_tool";
import { registerGetSkillTool } from "./tools/get_skill_tool";
import { registerSearchDatabaseSchemaTool } from "./tools/search_database_schema_tool";
import { registerGetStatusTool } from "./tools/get_status_tool";
import { registerReportAppTools } from "./tools/report_app_tools";
import {
   holdToPackage,
   type OnRefusal,
   type PackageUrlScope,
} from "./package_scope";
import { InvalidArgumentError } from "../errors";
import { accessIdentityOf } from "../service/governance/access_record";
import type { QueryUseCase } from "../usecases/query";
import { compareText } from "../compare_text";
import {
   parseSkill,
   type BundledSkill,
} from "../service/skills/build_skills_bundle";
import { BUNDLED_CATALOG } from "../service/skills/package_skills";
import { SKILL_MD } from "../service/skills/skill_files";
import { MCP_SERVER_INFO } from "./server_info";
import { attachPackageSkills } from "./skills_extension";

/** A bundled skill as a prompt: its body, then where to read its other files, since the relative paths in the text cannot be followed over MCP. */
function promptOf({ name, bodies }: BundledSkill) {
   const skill = parseSkill(bodies[SKILL_MD] ?? "", name);
   const others = Object.keys(bodies)
      .filter((file) => file !== SKILL_MD)
      .sort(compareText);
   if (others.length === 0) return skill;
   const pointer = `## Other files over MCP\n\nThis skill's other files are not part of this prompt. Where the text above names a relative path, read that file with get_skill, passing skill_name \`${skill.name}\` and the path as \`path\`.\n\nAvailable: ${others.join(", ")}.`;
   return { ...skill, body: `${skill.body}\n\n${pointer}` };
}

/** Parsed once at load: `initializeMcpServer` runs on every stateless MCP POST. */
const BUNDLED_PROMPTS = BUNDLED_CATALOG.map(promptOf);

// Orientation sent in the initialize response (the on-the-wire AGENTS.md).
// Workflow-focused, not a tool catalog (listTools covers that), so it does not
// drift as tools change.
// SECURITY: delivered pre-authorization, so it must stay STATIC. It may
// interpolate module-scope string LITERALS (e.g. RELOAD_FAILURE_IS_SAFE), never
// a constant read from process.env, nor environment, package, connection, or
// request data.
// The two parts of the orientation that differ on a package URL: how
// discovery starts, and the build-from-a-database paragraph, which names a
// tool a package URL does not offer.
const ALL_PACKAGES_DISCOVERY = `Start with get_context. Called with no arguments it lists the environments; with environment, that environment's packages; with scopes naming a package and no search_targets, that package's sources; with scopes naming a source, its fields. A level with one choice is entered, so a server with one package answers a no-argument call with its sources. To answer a question, send search_targets -- one per concept your question needs, each {target_type, search_text} -- with scopes naming exactly one environment and package: retrieval is indexed per package, so a search names one. A search that names none, when several packages are served, searches nothing and returns the packages, with a warning that starts "Search requires a package scope."; call again with one of them in scopes. Every listing is alphabetical, ignoring case. One call usually answers: the response is a sources array with the entities that matched nested inside each source, so there is no drill-down step. When a field you need is missing, a target is in unresolved_targets, or a warning says results were cut, call again with scopes[].source naming that source and one target per missing concept. Omit a target's search_text to enumerate that type instead of ranking it. list_packages also names every environment and package, and it is the only place a package that failed to load is visible rather than simply absent. Use the names it returns verbatim and do not guess. `;
const PACKAGE_URL_DISCOVERY = `This connection is to a package URL, so it serves one package: every tool answers for it, and a call that names another package is refused. Called with no arguments, get_context lists that package's sources; with scopes naming a source, its fields. To answer a question, send search_targets -- one per concept your question needs, each {target_type, search_text}; scopes may be left out, since they default to this package. Every listing is alphabetical, ignoring case. One call usually answers: the response is a sources array with the entities that matched nested inside each source, so there is no drill-down step. When a field you need is missing, a target is in unresolved_targets, or a warning says results were cut, call again with scopes[].source naming that source and one target per missing concept. Omit a target's search_text to enumerate that type instead of ranking it. list_packages and get_status report only this package, and list_packages is the only place it shows as failed to load rather than simply absent. Use the names the tools return verbatim and do not guess. `;
const BUILD_FROM_DATABASE = `To build a model from a database rather than from an existing package, start with search_database_schema: it lists the connections, their schemas, and their tables, and ranks those tables against a plain-English description of the data you want. Each table it returns carries the source line to start from. It returns metadata only, never a row value: with tableName, that one table's columns with their native types and collations, and its stats, never computed by counting rows.`;

// The paragraphs both orientations share. Only the discovery paragraph and
// BUILD_FROM_DATABASE differ between /mcp and a package URL.
const INTRO = `Malloy Publisher serves one or more Malloy semantic-model packages, so you can discover what data exists and answer questions against it, grounded in the names the model actually defines.`;
const QUERY_AND_RELOAD = `Then run a query with execute_query. To change a model: validate the edit with compile_model, save it, then call reload_package so the new sources and views become queryable by name without restarting the server. ${RELOAD_NEEDS_WATCH_MODE} ${RELOAD_FAILURE_IS_SAFE} In a watched environment, after every model edit, call reload_package before querying: the server serves the model compiled at the last load, not your files, and a watch-mode save that fails to compile is otherwise silent. An empty get_context result does not mean the package is empty; check get_status for load errors and stale packages before concluding there is no data.`;
const GUIDANCE = `Task-specific guidance is served two ways. As prompts you can fetch by name: malloy-getting-started to begin, malloy-modeling to build or change a model, malloy-analysis to explore and answer questions, and malloy-review to check correctness. And through get_skill, which serves the same built-in guides plus any a PACKAGE ships about itself: call it with a package scope before answering questions against a package you have not worked in, because a package can document its own conventions and can replace a built-in guide with its own version for that package, which the prompts do not reflect. A guide's relative paths (references/joins.md, scripts/check.py) are read with get_skill(skill_name, path).`;
const REPORTS = `To show the user a report (a dashboard or a data story the package defines), call list_reports for its path, then show_report: a host that supports MCP Apps draws it, filters and all, in the conversation, and every host gets its address in the Publisher web UI.`;
const REST_PORT = `Results and any charts render in the Publisher web UI on the REST port (4000 by default).`;

function orientation(discovery: string, buildFromDatabase?: string): string {
   return [
      INTRO,
      `${discovery}${QUERY_AND_RELOAD}`,
      buildFromDatabase,
      GUIDANCE,
      REPORTS,
      REST_PORT,
   ]
      .filter((paragraph) => paragraph !== undefined)
      .join("\n\n");
}

const MCP_INSTRUCTIONS = orientation(
   ALL_PACKAGES_DISCOVERY,
   BUILD_FROM_DATABASE,
);

// The orientation on a package URL. Static, like MCP_INSTRUCTIONS: it names no package.
const PACKAGE_URL_MCP_INSTRUCTIONS = orientation(PACKAGE_URL_DISCOVERY);

/**
 * Builds one MCP server over the services the composition root built. The
 * tools call those shared instances; none constructs its own controller.
 *
 * With `scope`, the server is a package URL's: every tool is held to that one
 * package (see `holdToPackage`).
 */
export function initializeMcpServer(
   services: McpServices,
   scope?: PackageUrlScope,
): McpServer {
   const {
      environmentStore,
      retrieval,
      queryUseCase,
      compileController,
      packageController,
      connectionController,
      querySlots,
      reportController,
      queryController,
      themeStore,
      testRunService,
   } = services;
   const mcpServer = new McpServer(MCP_SERVER_INFO, {
      instructions: scope ? PACKAGE_URL_MCP_INSTRUCTIONS : MCP_INSTRUCTIONS,
   });
   if (scope) {
      attachPackageSkills(mcpServer, environmentStore, scope);
      holdToPackage(mcpServer, scope, {
         onRefusal: recordQueryRefusal(queryUseCase),
      });
   }

   registerExecuteQueryTool(mcpServer, environmentStore, queryUseCase);
   registerGetContextTool(mcpServer, environmentStore, retrieval);
   registerListPackagesTool(mcpServer, environmentStore, scope);
   registerDocsSearchTool(mcpServer, environmentStore);
   registerCompileTool(mcpServer, compileController, querySlots);
   registerReloadPackageTool(mcpServer, packageController);
   registerRunTestsTool(mcpServer, testRunService);
   registerSearchDatabaseSchemaTool(
      mcpServer,
      environmentStore,
      connectionController,
      retrieval,
      querySlots,
   );
   registerGetStatusTool(mcpServer, environmentStore, scope);
   registerGetSkillTool(mcpServer, environmentStore, BUNDLED_CATALOG);
   registerGetWorkflowTool(mcpServer, environmentStore);
   registerGetSkillSetTool(mcpServer, environmentStore);
   registerReportAppTools(mcpServer, {
      environmentStore,
      reportController,
      queryController,
      themeStore,
   });
   // SDK v2 omits the code from input validation errors returned as tool text.
   mcpServer.server.use("tools/call", async (request, context, next) => {
      const result = await next(request, context).catch((error: unknown) => {
         // v1 reports a missing tool as an in-band error. Some clients call a
         // cached tool after switching from /mcp to a package URL.
         const name = request.params?.name;
         if (
            error instanceof ProtocolError &&
            error.code === ProtocolErrorCode.InvalidParams &&
            error.message === `Tool ${name} not found`
         ) {
            return {
               isError: true,
               content: [
                  {
                     type: "text",
                     text: `MCP error ${error.code}: ${error.message}`,
                  },
               ],
            };
         }
         throw error;
      });
      const content = result.content;
      const message = Array.isArray(content) ? content[0] : undefined;
      if (
         result.isError === true &&
         message?.type === "text" &&
         typeof message.text === "string" &&
         message.text.startsWith("Input validation error:")
      ) {
         message.text = `MCP error ${ProtocolErrorCode.InvalidParams}: ${message.text}`;
      }
      return result;
   });

   // Dual-channel: also expose each skill as an MCP prompt, so hosts that ingest
   // MCP but do not load skill files (e.g. Codex, ChatGPT, Cursor) can pull the
   // same guidance. Skill-aware hosts (Claude Code/Desktop) use the native skill
   // files. Note: MCP prompts are on-demand, so always-on "prevention" skills
   // become on-demand here; see docs/agent-skills/design-principles.md.
   for (const { name, description, body } of BUNDLED_PROMPTS) {
      mcpServer.registerPrompt(name, { description }, () => ({
         messages: [
            {
               role: "user" as const,
               content: { type: "text" as const, text: body },
            },
         ],
      }));
   }

   return mcpServer;
}

/**
 * An `execute_query` call a package URL refuses still writes its access
 * record (docs/access-record.md), as a `bad_request` naming the package the
 * call asked for: an out-of-package attempt is what an operator most wants
 * to see. Other tools write no record, refused or not.
 */
function recordQueryRefusal(queryUseCase: QueryUseCase): OnRefusal {
   return async (tool, args, extra, message) => {
      if (tool !== "execute_query") return;
      const text = (key: string) =>
         typeof args[key] === "string" ? (args[key] as string) : undefined;
      await queryUseCase.recordRefusal(
         {
            environmentName: text("environmentName") ?? "",
            packageName: text("packageName") ?? "",
            modelPath: text("modelPath") ?? "",
            sourceName: text("sourceName"),
            queryName: text("queryName"),
            query: text("query"),
            identity: accessIdentityOf(extra?.requestInfo?.headers),
         },
         new InvalidArgumentError(message),
      );
   };
}
