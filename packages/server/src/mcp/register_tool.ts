// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { McpServer, ServerContext } from "@modelcontextprotocol/server";
import type { Tracer } from "@opentelemetry/api";
import type { z } from "zod/v3";
import { errorCodeOf } from "../error_code";
import { logger, redactSensitive } from "../logger";
import { redactSecretsDeep } from "../redaction";
import { settings } from "../settings";
import { accessIdentityOf } from "../service/governance/access_record";
import { clipped, emitEvent, eventsEnabled } from "../service/logs/events";
import {
   lazyCounter,
   lazyHistogram,
   REQUEST_DURATION_BUCKETS_MS,
   withSpan,
} from "../telemetry";
import { classifyToolError } from "./handler_utils";
import { heldHandler, markHeld } from "./package_scope";
import type { RequestExtra } from "./request_extra";
import { ServerStartingError } from "../errors";
import { isStarting } from "../starting";
import { buildMalloyUri } from "./handler_utils";
import { toolInputSchema } from "./tool_schema";
import { jsonToolError, type ToolResult } from "./tool_response";

type ToolOutcome = "ok" | "error" | "exception" | "cancelled";

const toolCalls = lazyCounter(
   "publisher_mcp_tool_calls_total",
   "MCP tool calls. Labels: tool, outcome ('ok' answered, 'error' answered with isError, 'exception' threw, 'cancelled' the client cancelled the call).",
);
const toolDuration = lazyHistogram(
   "publisher_mcp_tool_duration_ms",
   "Wall-clock duration of an MCP tool call. Labels: tool, outcome.",
   { buckets: REQUEST_DURATION_BUCKETS_MS },
);

type Params<Shape extends z.ZodRawShape> = z.infer<z.ZodObject<Shape>>;

type ToolHandler<Shape extends z.ZodRawShape> = (
   params: Params<Shape>,
   extra: RequestExtra,
) => Promise<ToolResult>;

/** The longest a stored tool call's arguments are kept, in characters. */
const MAX_STORED_ARGUMENT_CHARS = 16_000;

/**
 * The argument keys whose values are given or filter values, at any depth:
 * `report_api` nests them under `body`, and `get_context` spells the filters
 * `filter_params`.
 */
const VALUE_BEARING_KEYS = new Set(["givens", "filterParams", "filter_params"]);

/** `value` with each entry's value replaced by `?`, its names kept; anything but an object becomes `?`. */
function redactedValues(value: unknown): unknown {
   if (value === undefined || value === null) return value;
   return typeof value === "object" && !Array.isArray(value)
      ? Object.fromEntries(Object.keys(value).map((key) => [key, "?"]))
      : "?";
}

/** `value` with every value-bearing key's values redacted, wherever it is. */
function withValuesRedacted(value: unknown): unknown {
   if (Array.isArray(value)) return value.map(withValuesRedacted);
   if (!value || typeof value !== "object") return value;
   return Object.fromEntries(
      Object.entries(value).map(([key, entry]) => [
         key,
         VALUE_BEARING_KEYS.has(key)
            ? redactedValues(entry)
            : withValuesRedacted(entry),
      ]),
   );
}

/**
 * The arguments as the logs store keeps them: given and filter values
 * replaced by `?` wherever they sit, names kept, as the access record keeps
 * no given value; a credential the log line would mask masked too
 * (logger.ts `redactSensitive`, by key); and a credential inside a string
 * (a signed URL's signature, a `CREATE SECRET`'s options) masked as an
 * operator's log masks it (redaction.ts `redactSecrets`).
 */
export function storedArguments(params: unknown): string {
   return JSON.stringify(
      redactSecretsDeep(
         withValuesRedacted(redactSensitive(params)),
         "operator",
      ) ?? null,
   );
}

/**
 * The characters of a result's text: each text block's, and each embedded
 * resource's text, which is where `execute_query` and the other JSON tools
 * put their answer.
 */
export function resultChars(
   result: ToolResult | undefined,
): number | undefined {
   if (!result) return undefined;
   let chars = 0;
   for (const block of result.content ?? []) {
      const text =
         block.type === "text"
            ? block.text
            : block.type === "resource"
              ? (block.resource as { text?: unknown }).text
              : undefined;
      if (typeof text === "string") chars += text.length;
   }
   return chars;
}

/**
 * The `_meta` keys a client's own id for the tool call is read from, first
 * found wins. MCP names none, so `toolUseId` is the generic key, and
 * `claudecode/toolUseId` is the one Claude Code sends.
 */
const TOOL_USE_ID_META_KEYS = ["toolUseId", "claudecode/toolUseId"] as const;

/** The client's own id for this tool call, from the request's `_meta`. */
function clientToolUseId(extra: RequestExtra | undefined): string | undefined {
   for (const key of TOOL_USE_ID_META_KEYS) {
      const id = extra?._meta?.[key];
      if (typeof id === "string") return id;
   }
   return undefined;
}

/**
 * Wraps a tool handler so each call runs in one `publisher.mcp.tool` span and
 * records one counter increment, one duration, one exit log line and one
 * `publisher.tool_call` event. The event is emitted inside the span, so it
 * carries the span's ids, which the `publisher.query` events of the queries
 * the call ran carry too.
 */
export function instrumentTool<Shape extends z.ZodRawShape>(
   tool: string,
   handler: ToolHandler<Shape>,
   tracer?: Tracer,
): ToolHandler<Shape> {
   return async (params, extra) => {
      const start = performance.now();
      let outcome: ToolOutcome = "exception";
      const finish = (result: ToolResult | undefined) => {
         // A client cancel is the caller's choice, not a tool fault.
         if (extra?.signal?.aborted) outcome = "cancelled";
         const durationMs = performance.now() - start;
         toolCalls().add(1, { tool, outcome });
         toolDuration().record(durationMs, { tool, outcome });
         logger.info("MCP tool call", {
            tool,
            outcome,
            durationMs: Math.round(durationMs),
         });
         emitToolCallEvent(tool, outcome, durationMs, params, extra, result);
      };
      return withSpan(
         "publisher.mcp.tool",
         { "mcp.tool.name": tool },
         async (span) => {
            let result: ToolResult | undefined;
            try {
               result = await handler(params, extra);
               outcome = extra?.signal?.aborted
                  ? "cancelled"
                  : result.isError === true
                    ? "error"
                    : "ok";
               span.setAttribute("mcp.tool.outcome", outcome);
               return result;
            } finally {
               finish(result);
            }
         },
         tracer,
      );
   };
}

function emitToolCallEvent(
   tool: string,
   outcome: ToolOutcome,
   durationMs: number,
   params: unknown,
   extra: RequestExtra | undefined,
   result: ToolResult | undefined,
): void {
   if (!eventsEnabled()) return;
   try {
      // Only when the store is on: a collector alone never gets what users
      // searched for unless the operator turned the store on as well.
      const args =
         settings.get("logs.enabled") &&
         settings.get("logs.toolArguments.enabled")
            ? clipped(storedArguments(params), MAX_STORED_ARGUMENT_CHARS)
            : undefined;
      emitEvent("publisher.tool_call", {
         "publisher.tool_call.tool": tool,
         "publisher.tool_call.outcome": outcome,
         "publisher.tool_call.duration_ms": Math.round(durationMs),
         "publisher.tool_call.caller": accessIdentityOf(
            extra?.requestInfo?.headers,
         ).caller,
         "publisher.tool_call.client_tool_use_id": clientToolUseId(extra),
         "publisher.tool_call.request_id":
            extra?.requestId === undefined
               ? undefined
               : String(extra.requestId),
         "publisher.tool_call.arguments": args?.text,
         "publisher.tool_call.arguments_clipped": args?.clipped,
         "publisher.tool_call.result_chars": resultChars(result),
      });
   } catch (error) {
      logger.warn("MCP tool call event not emitted", {
         tool,
         code: errorCodeOf(error),
      });
   }
}

/** What a tool's config may carry beyond its description and input schema. */
interface ToolConfigExtras {
   title?: string;
   annotations?: Record<string, unknown>;
   _meta?: Record<string, unknown>;
}

/** They read nothing of an environment. */
const ANSWERS_WHILE_STARTING = new Set(["get_status", "search_malloy_docs"]);

/**
 * Registers an instrumented tool. On a package URL's server, the call is held
 * to that package (package_scope.ts) inside the instrumentation, so a refusal
 * is counted and logged like any other error answer.
 */
export function registerTool<Shape extends z.ZodRawShape>(
   server: McpServer,
   name: string,
   description: string,
   inputSchema: Shape,
   handler: ToolHandler<Shape>,
   extras?: ToolConfigExtras,
): void {
   const held = heldHandler(
      server,
      name,
      handler as never,
   ) as ToolHandler<Shape>;
   const instrumented = instrumentTool<Shape>(name, async (params, extra) =>
      isStarting() && !ANSWERS_WHILE_STARTING.has(name)
         ? jsonToolError(
              buildMalloyUri({}, name),
              classifyToolError(name, "server", new ServerStartingError()),
           )
         : held(params, extra),
   );
   const callback = (
      params: Params<Shape>,
      context?: ServerContext | RequestExtra,
   ) => {
      if (!context || !("mcpReq" in context))
         return instrumented(params, context ?? {});
      const headers = context.http?.req?.headers;
      return instrumented(params, {
         requestId: context.mcpReq.id,
         modernResponse:
            (server.server.getNegotiatedProtocolVersion() ?? "") >=
            "2026-07-28",
         _meta: context.mcpReq._meta,
         signal: context.mcpReq.signal,
         requestInfo: headers
            ? { headers: Object.fromEntries(headers) }
            : undefined,
      });
   };
   server.registerTool(
      name,
      {
         ...extras,
         description,
         inputSchema: toolInputSchema(inputSchema),
      } as never,
      markHeld(server, callback) as never,
   );
}

/** A tool whose every failure becomes a classified isError answer. */
interface GuardedTool<Shape extends z.ZodRawShape> {
   name: string;
   description: string;
   inputSchema: Shape;
   /** classifyToolError's operation, and the `[MCP Tool <op>]` log prefix. */
   op: string;
   /** What the warn line says went wrong, e.g. "lookup failed". */
   failed: string;
   /** The malloy:// URI every answer carries. */
   uri(params: Params<Shape>): string;
   /** The resource an error answer names. */
   identifier(params: Params<Shape>): string;
   /** Request fields the warn line carries beside the error. */
   logFields?(params: Params<Shape>): Record<string, unknown>;
   /** Merged into the error payload, so it keeps the success shape's keys. */
   errorPayload?: Record<string, unknown>;
   run(
      params: Params<Shape>,
      uri: string,
      extra: RequestExtra,
   ): Promise<ToolResult>;
}

/**
 * Registers an instrumented tool that answers a thrown error with a clean
 * isError payload rather than a transport fault.
 */
export function registerGuardedTool<Shape extends z.ZodRawShape>(
   server: McpServer,
   tool: GuardedTool<Shape>,
): void {
   registerTool(
      server,
      tool.name,
      tool.description,
      tool.inputSchema,
      async (params, extra) => {
         const uri = tool.uri(params);
         try {
            return await tool.run(params, uri, extra);
         } catch (error) {
            logger.warn(`[MCP Tool ${tool.op}] ${tool.failed}`, {
               ...tool.logFields?.(params),
               error: error instanceof Error ? error.message : String(error),
            });
            return jsonToolError(
               uri,
               classifyToolError(tool.op, tool.identifier(params), error),
               tool.errorPayload,
            );
         }
      },
   );
}
