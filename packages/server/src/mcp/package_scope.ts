// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { buildMalloyUri } from "./handler_utils";
import type { RequestExtra } from "./request_extra";
import { jsonToolError, type ToolResult } from "./tool_response";

/**
 * The one package a package URL, `/mcp/package/{environment}/{package}`,
 * serves. A client connected there sees only that package.
 *
 * This keeps an agent in one package. It is not access control: the same
 * server answers `/mcp`, which sees every package.
 */
export interface PackageScope {
   environment: string;
   package: string;
}

/**
 * How a tool is held to the URL's package.
 *
 * - `names`: the call names a package in `environmentName` and `packageName`.
 *   Another package is refused. A name left out is filled in with the URL's.
 * - `scopes`: the call names a package in `scopes`. Another package is
 *   refused. Left out, the tool answers as it does without a package.
 * - `get_context`: like `scopes`, and `scopes` left out means the URL's
 *   package. `environment` must be the URL's environment.
 * - `own`: the tool takes no package. It reads no package data, or it is
 *   handed the scope and filters its own answer.
 * - `hidden`: not offered on a package URL.
 */
type ScopeRule = "names" | "scopes" | "get_context" | "own" | "hidden";

/**
 * Every tool's rule. A tool with no entry is not offered on a package URL, so
 * a new tool cannot reach other packages before someone decides how it is
 * held. `package_scope.spec.ts` fails until each registered tool has one.
 */
export const TOOL_SCOPE_RULES: Readonly<Record<string, ScopeRule>> = {
   execute_query: "names",
   compile_model: "names",
   reload_package: "names",
   list_reports: "names",
   show_report: "names",
   report_api: "names",
   get_context: "get_context",
   get_skill: "scopes",
   get_workflow: "scopes",
   get_skill_set: "scopes",
   search_malloy_docs: "own",
   list_packages: "own",
   get_status: "own",
   // Lists a connection's tables, which belong to no one package, and is for
   // building a model rather than answering from one.
   search_database_schema: "hidden",
};

type Args = Record<string, unknown>;

function label(environment: unknown, pkg: unknown): string {
   return `'${String(environment ?? "")}/${String(pkg ?? "")}'`;
}

/** The refusal for a `names` call, or undefined after filling in the gaps. */
function holdNames(args: Args, scope: PackageScope): string | undefined {
   const environment = args.environmentName ?? scope.environment;
   const pkg = args.packageName ?? scope.package;
   if (environment === scope.environment && pkg === scope.package) {
      args.environmentName = environment;
      args.packageName = pkg;
      return undefined;
   }
   return (
      `This MCP URL is scoped to package ${label(scope.environment, scope.package)}, ` +
      `but the call names ${label(environment, pkg)}. Fix: pass ` +
      `environmentName='${scope.environment}' and packageName='${scope.package}', ` +
      "or connect to the URL for the other package."
   );
}

/** The refusal for `scopes` naming another package, if any does. */
function holdScopes(args: Args, scope: PackageScope): string | undefined {
   const scopes = Array.isArray(args.scopes) ? (args.scopes as Args[]) : [];
   const outside = scopes.filter(
      (s) => s.environment !== scope.environment || s.package !== scope.package,
   );
   if (outside.length === 0) return undefined;
   return (
      `This MCP URL is scoped to package ${label(scope.environment, scope.package)}, ` +
      `so every scope must have environment '${scope.environment}' and package ` +
      `'${scope.package}'. Got ${outside.map((s) => label(s.environment, s.package)).join(", ")}. ` +
      "Fix: drop those scopes, or connect to the URL for the other package."
   );
}

function holdGetContext(args: Args, scope: PackageScope): string | undefined {
   const environment = args.environment;
   if (
      environment !== undefined &&
      environment !== null &&
      environment !== scope.environment
   ) {
      return (
         `This MCP URL is scoped to package ${label(scope.environment, scope.package)}, ` +
         `so \`environment\` must be '${scope.environment}'. Got '${String(environment)}'. ` +
         "Fix: leave `environment` out."
      );
   }
   const refused = holdScopes(args, scope);
   if (refused) return refused;
   if (!Array.isArray(args.scopes) || args.scopes.length === 0) {
      args.scopes = [
         { environment: scope.environment, package: scope.package },
      ];
   }
   return undefined;
}

const HOLD: Record<
   "names" | "scopes" | "get_context",
   (args: Args, scope: PackageScope) => string | undefined
> = { names: holdNames, scopes: holdScopes, get_context: holdGetContext };

/** Added to a tool's description on a package URL, so the agent reads the rule before it calls. */
const DESCRIPTION_NOTES: Record<string, string> = {
   names: "On a package URL (/mcp/package/{environment}/{package}), environmentName and packageName must name that package; a call naming another is refused.",
   scopes:
      "On a package URL (/mcp/package/{environment}/{package}), scopes may name only that package; scopes naming another are refused.",
   get_context:
      "On a package URL (/mcp/package/{environment}/{package}), a call with no scopes answers for that package, and scopes or environment naming another package are refused.",
   list_packages:
      "On a package URL (/mcp/package/{environment}/{package}), it lists only that package.",
   get_status:
      "On a package URL (/mcp/package/{environment}/{package}), it reports only that package and its environment.",
};

function noted(name: string, rule: ScopeRule, description?: string) {
   const note = DESCRIPTION_NOTES[rule] ?? DESCRIPTION_NOTES[name];
   if (note === undefined || description === undefined) return description;
   return `${description}\n\n${note}`;
}

type Callback = (args: Args, extra: RequestExtra) => Promise<ToolResult>;

/**
 * Holds every tool registered on `server` from here on to `scope`, by the
 * rule `TOOL_SCOPE_RULES` gives it. Call it before registering any tool.
 *
 * It wraps `registerTool` on this one server instance, so each tool's own
 * code stays the same on `/mcp` and on a package URL.
 */
export function holdToPackage(server: McpServer, scope: PackageScope): void {
   const register = server.registerTool.bind(server);
   const uri = buildMalloyUri({
      environment: scope.environment,
      package: scope.package,
   });
   server.registerTool = ((
      name: string,
      config: { description?: string },
      callback: Callback,
   ) => {
      const rule = TOOL_SCOPE_RULES[name];
      if (rule === undefined || rule === "hidden") {
         const handle = register(name, config as never, callback as never);
         handle.remove();
         return handle;
      }
      config = {
         ...config,
         description: noted(name, rule, config.description),
      };
      if (rule === "own")
         return register(name, config as never, callback as never);
      const hold = HOLD[rule];
      const held: Callback = async (args, extra) => {
         const refused = hold(args ?? {}, scope);
         if (refused) {
            return jsonToolError(uri, { message: refused, suggestions: [] });
         }
         return callback(args, extra);
      };
      return register(name, config as never, held as never);
   }) as typeof server.registerTool;
}

/** Whether a package belongs to `scope`. With no scope, every package does. */
export function inPackageScope(
   scope: PackageScope | undefined,
   environment: string | undefined,
   pkg?: string,
): boolean {
   if (scope === undefined) return true;
   if (environment !== scope.environment) return false;
   return pkg === undefined || pkg === scope.package;
}
