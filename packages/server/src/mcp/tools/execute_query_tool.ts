// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   McpServer,
   ProtocolError,
   ProtocolErrorCode,
} from "@modelcontextprotocol/server";
import { registerTool } from "../register_tool";
import {
   InvalidArgumentError,
   InvalidQueryRequestError,
   modelNotQueryable,
} from "../../errors";
import { z } from "zod/v3";
import type { GivenValue } from "@malloydata/malloy";
import { logger } from "../../logger";
import { accessIdentityOf } from "../../service/governance/access_record";
import type { Package } from "../../service/package/package";
import type {
   McpExposureReader,
   PackageLookup,
} from "../../service/server_root/environment_ports";
import { QueryUseCase, type QueryTransportOptions } from "../../usecases/query";
import { RESTRICTED_CONSTRUCTS, type ErrorDetails } from "../error_messages";
import {
   buildMalloyUri,
   classifyToolError,
   mapQuerySetupError,
   MCP_MODEL_RESOLUTION,
   modelNotFoundDetails,
} from "../handler_utils";
import type { RequestExtra } from "../request_extra";
import { jsonResource, jsonToolError } from "../tool_response";
import { buildQueryEnvelope } from "../query_envelope";
import { compactQueryPath, type QueryProvenance } from "../query_provenance";
import { bigIntReplacer } from "../../service/query/json_utils";
import { recordDeprecatedFilterUsage } from "../../deprecations/filter_deprecation";
import {
   MAX_REQUEST_TIMEOUT_MS,
   requestTimeoutMs,
} from "../../service/query/query_request_timeout";

/**
 * Malloy's two ways of saying a name is not in the model's namespace: a bare
 * reference ("Reference to undefined object 'x'") and a name used where the
 * compiler expected a definition ("'x' is not defined").
 */
function isUndefinedNameError(message: string): boolean {
   return (
      message.includes("is not defined") ||
      message.includes("Reference to undefined object")
   );
}

/**
 * The answering package's materialization mode for the path's `servedBy`, or
 * undefined when it cannot be read: like the path report itself, reporting
 * never fails a query.
 */
function materializationModeOf(pkg: Package) {
   try {
      return pkg.materialization().materializationMode();
   } catch {
      return undefined;
   }
}

const executeQueryShape = {
   environmentName: z
      .string()
      .describe("Environment name, as list_packages returns it."),
   packageName: z
      .string()
      .describe("Package containing the model, as list_packages returns it."),
   modelPath: z.string().describe("Path to the .malloy model file"),
   query: z
      .string()
      .optional()
      .describe(
         `Ad-hoc Malloy query code with exactly one run: statement; source: and query: definitions may come before it. Text with more than one run: is refused, so send each as its own call. Send it without sourceName and queryName: either one beside it is refused. Runs in restricted mode: it may not use ${RESTRICTED_CONSTRUCTS} — put those in a model file and reload instead.`,
      ),
   sourceName: z
      .string()
      .optional()
      .describe(
         "Source name for a view. A NAME, not Malloy code: one name exactly as get_context returned it, sent bare (the server quotes it, so a hyphen or a reserved word is fine — do not add backticks yourself). Anything richer, such as a parameterized source or an inline extension, goes in query.",
      ),
   queryName: z
      .string()
      .optional()
      .describe(
         "Named query or view. A NAME, not Malloy code, on the same terms as sourceName: one view name as get_context returned it. A dotted path (carriers.by_name), a refinement (by_carrier + { limit: 10 }), or anything containing a newline goes in query instead.",
      ),
   filterParams: z
      .record(z.union([z.string(), z.array(z.string())]))
      .optional()
      .describe(
         "Filter parameter values keyed by filter name. Used with sources that declare #(filter) annotations.",
      ),
   givens: z
      .record(z.unknown())
      .optional()
      .describe(
         "Per-query given values that override model defaults. Keys are given names declared in the model's given: block.",
      ),
   timeoutMs: z
      .number()
      .int()
      .positive()
      .max(MAX_REQUEST_TIMEOUT_MS)
      .optional()
      .describe(
         "This query's timeout in milliseconds, in place of the server's default, up to the server's query.maxTimeoutMs; more is refused. Only for a query known to scan a lot; omit it otherwise.",
      ),
   includeHiddenFilesAndSources: z
      .boolean()
      .optional()
      .describe(
         "Set true to also run the files and sources this package's index.malloy hides, so an author can test them without publishing them. It never bypasses #(authorize) or #(access_filter). Default false.",
      ),
};

// What a server offers unless its config is for authoring
// (isMcpIncludeHiddenFilesAndSources).
const { includeHiddenFilesAndSources: _authoringOnly, ...curatedShape } =
   executeQueryShape;

const EXECUTE_QUERY_DESCRIPTION = `Run a Malloy query against a model and return the rows. Takes either ad-hoc Malloy in query, or a named view/query via queryName (with sourceName for a view).

## Contract rules
- Check _limit_hit before reporting any total, count, or "top N". True means the server's default cap cut the result off and more rows exist, so what came back is a partial set, not the answer.
- Never sum or count the returned rows to state a total when _limit_hit or _rows_truncated is set. Aggregate in the query instead.
- _returned_rows: 0 with _rows_truncated set means one row was too large to send, NOT that nothing matched. Do not report it as an empty result.
- Use source, view, and field names exactly as get_context returned them. sourceName/queryName take one NAME each, never Malloy code — they are quoted for you, so send even a hyphenated name bare, and put anything richer (a dotted path, a refinement, a definition) in query.
- One run: per call. query may define sources and queries first, but more than one run: statement is refused rather than run; send each question as its own call.
- query is RESTRICTED: no raw SQL/import/##! (see its param doc).

## Response
JSON, Credible's execute_query shape plus _columns, servedFrom and path:
- rows: flat objects keyed by column name.
- _columns: each column's type and, where set, subtype, timeframe, label, measure, format (currency, percent...), timezone (absent: UTC), nest fields. Counts toward the payload cap.
- _meta: what flat rows drop (schema, render tags, annotations, connection_name, query_timezone).
- _query_row_limit: the cap pushed into the SQL; _limit_source: "query" for the query's own limit:/top:, else "server_default".
- _limit_hit: the row count equals a server_default cap; a query's own limit:/top: never sets it.
- _rows_truncated / _total_rows / _returned_rows: only when the payload cap dropped rows.
- _query_id: the warehouse query-history id, where enabled.
- servedFrom: "database" (stored table), "extract" (partly or all) or "live_fallback"; null if live.
- path.servedBy: kind, tier, tableId, via, mode (e.g. local, published; simulated under simulation). Live adds path.firstSkip (reason, code, message): why the source's own table, else the first, was skipped.
- warning, renderLogErrors: only when they apply.

Values above 2^53 come back as JSON strings.`;

/**
 * execute_query's documented differences from the REST query route. Each
 * call adds the hooks that keep the refusal details it answers with.
 */
const MCP_QUERY_OPTIONS: QueryTransportOptions = {
   // The package's `latest`; a notebook or a missing model is refused while
   // resolving, with MCP's own 404 wording, and the model compiles eagerly.
   ...MCP_MODEL_RESOLUTION,
   // The envelope is built from `compactResult`, so cap that shape:
   // measuring the wrapped result would 413 on bytes the agent never
   // receives.
   shape: "compact",
   // MCP sends no #(authorize) bypass, ever.
   honorBypassAuthorize: false,
   // Shares the HTTP routes' slot pool so an agent loop cannot bypass
   // PUBLISHER_MAX_CONCURRENT_QUERIES; the label separates MCP load on the
   // dashboard. Taken after the model resolves.
   querySlotLabel: "mcp:executeQuery",
   surface: "mcp",
   noLayersLogMessage:
      "[MCP Tool executeQuery] No query-metadata layers for connection",
};

export function registerExecuteQueryTool(
   mcpServer: McpServer,
   environmentStore: PackageLookup & Partial<McpExposureReader>,
   queryUseCase: QueryUseCase,
): void {
   const offerHidden =
      environmentStore.mcpIncludeHiddenFilesAndSources === true;
   registerTool(
      mcpServer,
      "execute_query",
      EXECUTE_QUERY_DESCRIPTION,
      // Typed as the full shape so the handler can name the parameter; the
      // offerHidden check below is what holds when it is not offered.
      (offerHidden
         ? executeQueryShape
         : curatedShape) as typeof executeQueryShape,
      async (params, extra?: RequestExtra) => {
         const {
            environmentName,
            packageName,
            modelPath,
            query,
            sourceName,
            queryName,
            filterParams,
            givens,
         } = params;
         // A caller can send the key even when the schema leaves it out, so
         // the setting decides, not the argument alone.
         const includeHiddenFilesAndSources =
            offerHidden && params.includeHiddenFilesAndSources === true;

         logger.debug("[MCP Tool executeQuery] Received params", { params });

         // A timeoutMs over query.maxTimeoutMs (or not a whole number of
         // milliseconds) is the caller's to fix: refused as a bad argument.
         let timeoutMs: number | undefined;
         try {
            timeoutMs = requestTimeoutMs(params.timeoutMs);
         } catch (error) {
            const message = (error as Error).message;
            // An argument the handler refuses still writes its access record
            // (docs/access-record.md), as a bad request.
            await queryUseCase.recordRefusal(
               {
                  environmentName,
                  packageName,
                  modelPath,
                  sourceName,
                  queryName,
                  query,
                  identity: accessIdentityOf(extra?.requestInfo?.headers),
               },
               new InvalidArgumentError(message),
            );
            throw invalidQueryParameters(message);
         }
         let refusal: ErrorDetails | undefined;
         let pkg: Package | undefined;
         try {
            return await queryUseCase.run(
               {
                  environmentName,
                  packageName,
                  modelPath,
                  sourceName,
                  queryName,
                  query,
                  filterParams,
                  givens: givens as Record<string, GivenValue> | undefined,
                  includeHiddenFilesAndSources,
                  // A cancelled call stops the query at the driver.
                  clientSignal: extra?.signal,
                  ...(timeoutMs !== undefined ? { timeoutMs } : {}),
                  identity: accessIdentityOf(extra?.requestInfo?.headers),
               },
               {
                  ...MCP_QUERY_OPTIONS,
                  // A setup refusal answers with the details worded here, in
                  // the catch below.
                  modelNotFound: (command) => {
                     refusal = modelNotFoundDetails(command);
                     return modelNotQueryable(command.modelPath);
                  },
                  // The answering package, for the catch's reload advice.
                  resolveModel: async (store, command) => {
                     const resolved = await MCP_MODEL_RESOLUTION.resolveModel(
                        store,
                        command,
                     );
                     pkg = resolved.pkg;
                     return resolved;
                  },
                  onSetupError: (error) => {
                     refusal = mapQuerySetupError(error, {
                        environmentName,
                        packageName,
                        modelPath,
                     });
                  },
               },
               ({
                  pkg: answering,
                  result: {
                     result,
                     compactResult,
                     rowLimit,
                     rowLimitSource,
                     queryCorrelationId,
                     renderLogs,
                     servedFrom,
                     path,
                  },
               }) => {
                  recordDeprecatedFilterUsage({ filterParams });

                  const resultUri = buildMalloyUri(
                     {
                        environment: environmentName,
                        package: packageName,
                        resourceType: "models" as const,
                        resourceName: modelPath,
                     },
                     "result",
                  );

                  // Where the answer came from: REST's `servedFrom`, and its
                  // path report cut down to what answered and, for a live
                  // answer, the first table that could not. Both are what the
                  // query pipeline already produced for this request, as the
                  // REST route returns them; nothing is computed again here.
                  const provenance: QueryProvenance | undefined =
                     servedFrom === undefined
                        ? undefined
                        : {
                             servedFrom,
                             ...(path
                                ? {
                                     path: compactQueryPath(
                                        path,
                                        materializationModeOf(answering),
                                     ),
                                  }
                                : {}),
                          };

                  const envelope = buildQueryEnvelope(
                     compactResult,
                     rowLimit,
                     result,
                     renderLogs.map((log) => log.message),
                     undefined,
                     rowLimitSource,
                     queryCorrelationId,
                     provenance,
                  );

                  // A capped or truncated result, and a broken render tag, are the
                  // things an agent most needs to notice, so they are stated in text
                  // rather than left for a client that parses the payload.
                  const notes = [
                     envelope.warning,
                     envelope.renderLogErrors &&
                        `Render tag problems: ${envelope.renderLogErrors.join("; ")}`,
                  ].filter(Boolean);

                  return jsonResource(resultUri, envelope, {
                     space: 2,
                     // BigInt reaches here: compactResult is raw driver output and
                     // DuckDB returns count() as one.
                     replacer: bigIntReplacer,
                     text: notes.length > 0 ? notes.join("\n\n") : undefined,
                  });
               },
            );
         } catch (queryError) {
            // The request's shape (query_target.ts), refused inside the
            // record and answered as the protocol error.
            if (queryError instanceof InvalidQueryRequestError) {
               throw invalidQueryParameters(queryError.message);
            }
            if (refusal) {
               return jsonToolError(
                  "error://executeQuery/modelAccess",
                  refusal,
               );
            }
            if (extra?.signal?.aborted) {
               logger.info("execute_query cancelled by the client", {
                  environmentName,
                  packageName,
                  modelPath,
               });
               return jsonToolError("error://executeQuery/cancelled", {
                  message: "The call was cancelled before the query finished.",
                  suggestions: [],
               });
            }
            logger.error(
               `[MCP Server Error] Error executing query in ${environmentName}/${packageName}/${modelPath}:`,
               { error: queryError },
            );
            // By class: a slot refusal also lands here, and must say "retry",
            // not "check your syntax".
            const errorDetails: ErrorDetails = classifyToolError(
               "executeQuery",
               `${environmentName}/${packageName}/${modelPath}`,
               queryError,
            );

            // An undefined name is also what an author gets after saving a new
            // source or view without reloading, so point at the reload too. A
            // published version never changes, so reloading it does nothing:
            // there the way to a new name is a new version.
            const suggestions = [...errorDetails.suggestions];
            if (isUndefinedNameError(errorDetails.message)) {
               suggestions.push(
                  pkg?.getVersionId() !== undefined
                     ? "This package serves published versions, which never change, so reload_package does not pick up a source or view added or renamed on disk. Publish the change as a new version (bump `version` in publisher.json), then query it once it is the package's latest."
                     : "If you added or renamed this source or view on disk after the server loaded the package, the running model is still the one compiled at boot. Call reload_package for this package, then retry.",
               );
            }

            return jsonToolError("error://executeQuery/queryExecution", {
               ...errorDetails,
               suggestions,
            });
         }
      },
   );
}
function invalidQueryParameters(message: string): ProtocolError {
   const code = ProtocolErrorCode.InvalidParams;
   return new ProtocolError(code, `MCP error ${code}: ${message}`);
}
