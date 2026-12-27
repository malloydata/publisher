// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { McpServer } from "@modelcontextprotocol/server";
import type { z } from "zod/v3";
import { EnvironmentNotFoundError, PackageNotFoundError } from "../errors";
import type { ErrorDetails } from "./error_messages";
import { buildMalloyUri, classifyToolError } from "./handler_utils";
import type { RequestExtra } from "./request_extra";
import { toolInputSchema } from "./tool_schema";
import { jsonToolError, type ToolResult } from "./tool_response";

/** A package URL's path under `/mcp`, in the REST grammar: a plural collection, then the id. */
export const PACKAGE_URL_PATH =
   "/mcp/environments/{environmentName}/packages/{packageName}";

/**
 * The one package a package URL serves. A client connected there sees only
 * that package.
 *
 * This keeps an agent in one package. It is not access control: the same
 * server answers `/mcp`, which sees every package. It narrows the package,
 * not the tools: `compile_model` and `reload_package` are still served.
 */
export interface PackageUrlScope {
   environment: string;
   package: string;
}

/**
 * The `reason` of every refusal a package URL sends. A client branches on it,
 * not on the message, whose wording may change.
 */
export const PACKAGE_OUT_OF_SCOPE = "PACKAGE_OUT_OF_SCOPE";

/**
 * How a tool is held to the URL's package. One rule for every argument that
 * names a package: left out, it means the URL's package; present, it must
 * equal it.
 *
 * - `names`: the call names a package in `environmentName` and `packageName`.
 * - `scopes`: the call names a package in `scopes`. Left out or empty, it is
 *   filled with the URL's package.
 * - `get_context`: like `scopes`, and `environment` must be the URL's.
 * - `own`: the tool takes no package. It reads no package data, or it is
 *   handed the scope and filters its own answer.
 * - `hidden`: not offered on a package URL.
 */
type ScopeRule = "names" | "scopes" | "get_context" | "own" | "hidden";

/**
 * Every tool's rule. A tool with no entry is not offered on a package URL, so
 * a new tool cannot reach other packages before someone decides how it is
 * held. `package_scope.spec.ts` fails until each registered tool has one, and
 * until each `names` or `scopes` tool's input schema has the fields its rule
 * reads.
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

function scopedTo(scope: PackageUrlScope): string {
   return `This MCP URL is scoped to package ${label(scope.environment, scope.package)}`;
}

/** The refusal for a `names` call, or undefined after filling in the gaps. */
function holdNames(args: Args, scope: PackageUrlScope): string | undefined {
   const environment = args.environmentName ?? scope.environment;
   const pkg = args.packageName ?? scope.package;
   if (environment === scope.environment && pkg === scope.package) {
      args.environmentName = environment;
      args.packageName = pkg;
      return undefined;
   }
   return (
      `${scopedTo(scope)}, but the call names ${label(environment, pkg)}. ` +
      `Fix: pass environmentName='${scope.environment}' and packageName='${scope.package}'.`
   );
}

/** The refusal for `scopes` naming another package, or undefined after filling them in. */
function holdScopes(args: Args, scope: PackageUrlScope): string | undefined {
   const scopes = Array.isArray(args.scopes) ? (args.scopes as Args[]) : [];
   const outside = scopes.filter(
      (s) => s.environment !== scope.environment || s.package !== scope.package,
   );
   if (outside.length > 0) {
      return (
         `${scopedTo(scope)}, so every scope must have environment '${scope.environment}' and package ` +
         `'${scope.package}'. Got ${outside.map((s) => label(s.environment, s.package)).join(", ")}. ` +
         "Fix: drop those scopes."
      );
   }
   if (scopes.length === 0) {
      args.scopes = [
         { environment: scope.environment, package: scope.package },
      ];
   }
   return undefined;
}

function holdGetContext(
   args: Args,
   scope: PackageUrlScope,
): string | undefined {
   const environment = args.environment;
   if (
      environment !== undefined &&
      environment !== null &&
      environment !== scope.environment
   ) {
      return (
         `${scopedTo(scope)}, so \`environment\` must be '${scope.environment}'. ` +
         `Got '${String(environment)}'. Fix: leave \`environment\` out.`
      );
   }
   return holdScopes(args, scope);
}

const HOLD: Record<
   "names" | "scopes" | "get_context",
   (args: Args, scope: PackageUrlScope) => string | undefined
> = { names: holdNames, scopes: holdScopes, get_context: holdGetContext };

/** The argument fields each holding rule reads, for the spec that ties a rule to its tool's schema. */
export const RULE_FIELDS: Readonly<
   Record<"names" | "scopes" | "get_context", readonly string[]>
> = {
   names: ["environmentName", "packageName"],
   scopes: ["scopes"],
   get_context: ["scopes", "environment"],
};

const ON = `On a package URL (${PACKAGE_URL_PATH})`;

/** Added to a tool's description on a package URL, so the agent reads the rule before it calls. */
const DESCRIPTION_NOTES: Record<string, string> = {
   names: `${ON}, environmentName and packageName left out mean that package, and a call naming another is refused.`,
   scopes: `${ON}, scopes left out mean that package, and scopes naming another are refused.`,
   get_context: `${ON}, a call with no scopes answers for that package, and scopes or environment naming another package are refused.`,
   list_packages: `${ON}, it lists only that package. Before its first load ends the list can be empty; get_status says whether it is loading.`,
   get_status: `${ON}, it reports only that package and its environment, and names the package in the environment's \`loading\` while it loads for the first time.`,
};

/**
 * `inputSchema` with every field the rule fills made optional. The SDK
 * validates a call against the schema before the callback runs, so a field
 * left required would refuse the call before the hold could fill it in.
 */
function loosened(rule: ScopeRule, inputSchema: z.ZodRawShape): z.ZodRawShape {
   if (!(rule in RULE_FIELDS)) return inputSchema;
   const shape = { ...inputSchema };
   for (const field of RULE_FIELDS[rule as keyof typeof RULE_FIELDS]) {
      const type = shape[field];
      if (type !== undefined && !type.isOptional())
         shape[field] = type.optional();
   }
   return shape;
}

function noted(name: string, rule: ScopeRule, description?: string) {
   const note = DESCRIPTION_NOTES[rule] ?? DESCRIPTION_NOTES[name];
   if (note === undefined || description === undefined) return description;
   return `${description}\n\n${note}`;
}

type Callback = (args: Args, extra: RequestExtra) => Promise<ToolResult>;

/** Told of each call a package URL refuses, so it can be recorded. */
export type OnRefusal = (
   tool: string,
   args: Args,
   extra: RequestExtra,
   message: string,
) => Promise<void>;

interface Holder {
   scope: PackageUrlScope;
   uri: string;
   onRefusal?: OnRefusal;
   /** The callbacks `heldHandler` built, which the registerTool wrapper accepts for a held rule. */
   held: WeakSet<object>;
}

const HOLDERS = new WeakMap<McpServer, Holder>();

/**
 * Holds every tool registered on `server` from here on to `scope`, by the
 * rule `TOOL_SCOPE_RULES` gives it. Call it before registering any tool.
 *
 * The hold itself runs inside each tool's instrumentation: `registerTool`
 * (register_tool.ts) asks {@link heldHandler} for it, so a refusal is counted
 * and logged like any other error answer. Here, `registerTool` on this one
 * server instance is wrapped to hide the tools a package URL does not offer,
 * to add the rule to each description, to make the fields a rule fills in
 * optional, and to refuse to register a held tool
 * whose callback did not come through `heldHandler`, so one that bypasses it
 * fails at startup rather than serving unheld.
 */
export function holdToPackage(
   server: McpServer,
   scope: PackageUrlScope,
   options: { onRefusal?: OnRefusal } = {},
): void {
   const holder: Holder = {
      scope,
      uri: buildMalloyUri({
         environment: scope.environment,
         package: scope.package,
      }),
      onRefusal: options.onRefusal,
      held: new WeakSet(),
   };
   HOLDERS.set(server, holder);
   const register = server.registerTool.bind(server);
   server.registerTool = ((
      name: string,
      config: {
         description?: string;
         inputSchema?: ReturnType<typeof toolInputSchema>;
      },
      callback: Callback,
   ) => {
      const rule = TOOL_SCOPE_RULES[name];
      if (rule === undefined || rule === "hidden") {
         const handle = register(name, config as never, callback as never);
         handle.remove();
         return handle;
      }
      if (rule !== "own" && !holder.held.has(callback)) {
         throw new Error(
            `MCP tool '${name}' is held to a package URL's package but was not registered through registerTool, so its calls would not be held.`,
         );
      }
      return register(
         name,
         {
            ...config,
            description: noted(name, rule, config.description),
            inputSchema:
               config.inputSchema &&
               toolInputSchema(loosened(rule, config.inputSchema.shape)),
         } as never,
         callback as never,
      );
   }) as typeof server.registerTool;
}

/**
 * `handler`, held to `server`'s package URL when it has one. `registerTool`
 * calls it and instruments the result, so the hold runs inside the tool's
 * span, counter and log line. Pass the instrumented callback to
 * {@link markHeld} before registering it.
 */
export function heldHandler<H extends Callback>(
   server: McpServer,
   name: string,
   handler: H,
): H {
   const holder = HOLDERS.get(server);
   const rule = TOOL_SCOPE_RULES[name];
   if (
      holder === undefined ||
      rule === undefined ||
      rule === "own" ||
      rule === "hidden"
   ) {
      return handler;
   }
   const hold = HOLD[rule];
   return (async (args: Args, extra: RequestExtra) => {
      const message = hold(args ?? {}, holder.scope);
      if (message === undefined) return handler(args, extra);
      await holder.onRefusal?.(name, args ?? {}, extra, message);
      return jsonToolError(holder.uri, {
         message,
         suggestions: [],
         reason: PACKAGE_OUT_OF_SCOPE,
      });
   }) as H;
}

/** Marks `callback` as the instrumented form of a {@link heldHandler}, so a held server registers it. */
export function markHeld<C extends object>(server: McpServer, callback: C): C {
   HOLDERS.get(server)?.held.add(callback);
   return callback;
}

/** Whether a package belongs to `scope`. With no scope, every package does. */
export function inPackageScope(
   scope: PackageUrlScope | undefined,
   environment: string | undefined,
   pkg?: string,
): boolean {
   if (scope === undefined) return true;
   if (environment !== scope.environment) return false;
   return pkg === undefined || pkg === scope.package;
}

/** What a package URL naming no served package answers `list_packages` and `get_status` with: the answer any missing package, or an environment not served, gets. */
export function packageNotFoundDetails(
   scope: PackageUrlScope,
   environmentServed: boolean,
): ErrorDetails {
   if (!environmentServed) {
      return classifyToolError(
         "environmentNotFound",
         `environment '${scope.environment}'`,
         new EnvironmentNotFoundError(
            `Environment ${scope.environment} not found`,
         ),
      );
   }
   return classifyToolError(
      "packageNotFound",
      `package '${scope.package}' in environment '${scope.environment}'`,
      new PackageNotFoundError(
         `Package ${scope.package} not found in environment ${scope.environment}`,
      ),
   );
}
