// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The query pipeline REST and MCP share: find the model a request names, then
 * run the query under the timeout and read its render tags. What each surface
 * decides for itself (its refusals and their wording, which shape it sends,
 * the authorize bypass, the concurrency slot) stays with the caller.
 */

import type { GivenValue } from "@malloydata/malloy";
import { validateRenderTags } from "@malloydata/render-validator";
import { getQueryTimeoutMs } from "../config";
import { runWithQueryTimeout } from "../service/query/query_timeout";
import type { QueryAudit } from "../service/governance/access_record";
import type { Environment } from "../service/environment/environment";
import type { PackageLookup } from "../service/server_root/environment_ports";
import type { FilterParams } from "../service/governance/filter";
import type { Model } from "../service/package/model";
import { QueryPrivileges } from "../service/query/model_query_request";
import type { Package } from "../service/package/package";
import type { ModelQueryMetadataInput } from "../service/connections/query_metadata";
import { assertResultTagCopies } from "../service/core/annotations/tag_copies";
import { filterPublisherOwnedRenderLogs } from "../service/reports/report_manifest";
import {
   type EnvironmentName,
   parseEnvironmentName,
   parsePackageName,
   tryParseModelPath,
   type VersionRef,
} from "../service/core/identity";
import { statementTimeoutFor } from "../settings/registry/timeouts";
import { packageToAnswer, withModel } from "../service/package/load_package";

/**
 * The environment a query names, admitted for query traffic: shed load (503)
 * before any disk / DB work rather than crash partway through a query.
 * Loaded packages bypass the package-load admission gate, so this is the only
 * guard for query traffic on a hot pod.
 */
async function admitQueryEnvironment(
   environmentStore: PackageLookup,
   environmentName: EnvironmentName,
): Promise<Environment> {
   const environment = await environmentStore.getEnvironment(
      environmentName,
      false,
   );
   environment.assertCanAdmitQuery();
   return environment;
}

/**
 * The environment, admitted for query traffic, and the package version and
 * model a request names. `model` is undefined when the package serves no
 * such file; how to refuse that is the caller's.
 *
 * The names arrive as the request carried them (the access record logs them
 * so) and are parsed here, in the order the lookups have always checked
 * them: the environment, its admission, then the package. A model path no
 * package could serve is no model, not a malformed request, as on the query
 * path it always was.
 */
export async function resolveQueryModel(
   environmentStore: PackageLookup,
   names: {
      environmentName: string;
      packageName: string;
      modelPath: string;
      version?: VersionRef;
   },
): Promise<{ environment: Environment; pkg: Package; model?: Model }> {
   const environment = await admitQueryEnvironment(
      environmentStore,
      parseEnvironmentName(names.environmentName),
   );
   const pkg = await packageToAnswer(
      environment,
      parsePackageName(names.packageName),
      { versionId: names.version },
   );
   const modelPath = tryParseModelPath(names.modelPath);
   return {
      environment,
      pkg,
      model: modelPath === undefined ? undefined : pkg.getModel(modelPath),
   };
}

interface ModelQueryRequest {
   sourceName?: string;
   queryName?: string;
   query?: string;
   filterParams?: FilterParams;
   bypassFilters?: boolean;
   givens?: Record<string, GivenValue>;
   queryMetadataInput: ModelQueryMetadataInput;
   /** The shape the caller sends, so exactly that one is built and byte-capped. */
   shape: "compact" | "full";
   bypassAuthorize?: boolean;
   includeHiddenFilesAndSources?: boolean;
   /** Aborted when the client goes away: cancels the query at the driver. */
   clientSignal?: AbortSignal;
   /** Overrides PUBLISHER_QUERY_TIMEOUT_MS for this query. */
   timeoutMs?: number;
   /** The surface publisher_query_cancelled_total names a cancelled query by; REST's `model` when absent. */
   surface?: "model" | "mcp";
}

/** Run a query under its timeout (PUBLISHER_QUERY_TIMEOUT_MS unless the request names one) and read the render tags it carries. */
export async function runModelQuery(
   audit: QueryAudit,
   pkg: Package,
   modelPath: string,
   model: Model,
   request: ModelQueryRequest,
) {
   const outcome = await runWithQueryTimeout(
      (abortSignal) =>
         model.runQuery(
            audit,
            {
               sourceName: request.sourceName,
               queryName: request.queryName,
               query: request.query,
               filterParams: request.filterParams,
               givens: request.givens,
               abortSignal,
               queryMetadataInput: request.queryMetadataInput,
               responseShape: request.shape,
               // REST sends no zones, so none are worked out for it.
               columnTimezones: request.surface === "mcp",
            },
            QueryPrivileges.of({
               bypassFilters: request.bypassFilters,
               bypassAuthorize: request.bypassAuthorize,
               includeHiddenFilesAndSources:
                  request.includeHiddenFilesAndSources,
            }),
         ),
      request.timeoutMs ?? getQueryTimeoutMs(),
      request.clientSignal,
      // Malloy's runner hands the signal to the driver's `runSQL`.
      { surface: request.surface ?? "model", signalReachesDriver: true },
      // A request with its own timeout gets statements 30 s shorter, as
      // query.timeoutMs gives sessions.queryStatementTimeoutMs.
      request.timeoutMs !== undefined
         ? statementTimeoutFor(request.timeoutMs)
         : undefined,
   );
   // Render-tag validation reads the FULL Malloy result: the tags live in its
   // schema annotations, which the flat rows do not carry.
   assertResultTagCopies(outcome.result);
   const renderLogs = filterPublisherOwnedRenderLogs(
      validateRenderTags(outcome.result),
      await withModel(
         pkg,
         modelPath,
         (model) => model?.carriesReportTag() ?? false,
      ),
   );
   return { ...outcome, renderLogs };
}
