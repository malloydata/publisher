// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { components } from "../api";
import { API_PREFIX } from "../constants";
import type { AccessIdentity } from "../service/governance/access_record";
import type { VersionRef } from "../service/core/identity";
import type { FilterParams } from "../service/governance/filter";
import type { GivenValue } from "@malloydata/malloy";
import { type QueryUseCase, REST_QUERY_OPTIONS } from "../usecases/query";

type ApiQuery = components["schemas"]["QueryResult"];

/** What a query request asks for, and of whom. */
export interface QueryRequest {
   environmentName: string;
   packageName: string;
   modelPath: string;
   sourceName?: string;
   queryName?: string;
   query?: string;
   compactJson?: boolean;
   filterParams?: FilterParams;
   bypassFilters?: boolean;
   givens?: Record<string, GivenValue>;
   /** Unvalidated: a bad bag becomes a 400 here, not a connector refusal. */
   queryMetadata?: unknown;
   queryClass?: unknown;
   /** The published version to query; absent, empty or `latest` means `latest`. */
   versionId?: VersionRef;
   /**
    * Skip `#(authorize)` gates for this request. Set from the
    * `x-publisher-bypass-authorize` request header only, never from the body.
    * Orthogonal to {@link bypassFilters} — see {@link Model.runQuery}.
    */
   bypassAuthorize?: boolean;
   /** Lift the package's surface for this request (see {@link Model.runQuery}). */
   includeHiddenFilesAndSources?: boolean;
   /** Aborted when the HTTP client disconnects: cancels the query with it. */
   clientSignal?: AbortSignal;
   /** The request's own timeout, checked against query.maxTimeoutMs. */
   timeoutMs?: number;
   /** The caller from the deployment's header and the trace id, for the access record. */
   identity: AccessIdentity;
}

/** `path` with its `servedBy.tableSql` left out: a compact response carries no SQL. */
function pathWithoutTableSql<P extends { servedBy: { tableSql?: string } }>(
   path: P,
): P {
   if (path.servedBy.tableSql === undefined) return path;
   const { tableSql: _sql, ...servedBy } = path.servedBy;
   return { ...path, servedBy };
}

/**
 * The REST adapter over {@link QueryUseCase}: runs it with
 * {@link REST_QUERY_OPTIONS} (the bypass header honored, REST's 404 wording)
 * and shapes the `QueryResult`.
 */
export class QueryController {
   constructor(private readonly queryUseCase: QueryUseCase) {}

   /**
    * Answer a query and emit its access record (`access_record.ts`), on
    * success and on refusal alike.
    *
    * The query slot is taken inside the record once the model resolves,
    * under `querySlotLabel` (the route's pattern, or the MCP report panel's
    * fixed label): a request whose model does not resolve answers that
    * refusal and never the cap's, and a refusal at the cap is recorded.
    */
   public async getQuery(
      request: QueryRequest,
      {
         querySlotLabel,
         surface,
      }: { querySlotLabel: string; surface?: "model" | "mcp" },
   ): Promise<ApiQuery> {
      const { environmentName, packageName, modelPath } = request;
      return this.queryUseCase.run(
         { ...request, version: request.versionId },
         {
            ...REST_QUERY_OPTIONS,
            querySlotLabel,
            ...(surface !== undefined ? { surface } : {}),
            // Serialize and byte-cap exactly the shape this request receives.
            shape: request.compactJson === true ? "compact" : "full",
         },
         ({
            result: {
               serializedResult,
               rowLimit,
               rowLimitSource,
               queryCorrelationId,
               servedFrom,
               inputsCheckedAt,
               path,
               executionTimeMs,
               queryCostBytes,
               renderLogs,
            },
         }) =>
            ({
               // Serialized by the model: re-stringifying here would copy the
               // payload, and an oversized one would surface as a bare 500 rather
               // than the byte cap's 413.
               result: serializedResult,
               resource: `${API_PREFIX}/environments/${environmentName}/packages/${packageName}/models/${modelPath}/query`,
               renderLogs: renderLogs.length > 0 ? renderLogs : undefined,
               // The row cap the database applied and whether it was the query's
               // own or the server default, so a caller can tell a complete result
               // from a truncated one (it depends on server config).
               queryRowLimit: rowLimit,
               queryRowLimitSource: rowLimitSource,
               queryCorrelationId,
               // The tier that answered (`servedFromOf`): `database` (a
               // database `#@ persist` hit included), `extract`,
               // `live_fallback`, or `null` for a live answer. See the field's description in
               // `api-doc.yaml`.
               servedFrom,
               ...(inputsCheckedAt ? { inputsCheckedAt } : {}),
               // What answered and why, every tier included (D1). A compact
               // response stays SQL-free, as it always was: the SQL that read
               // the table rides only beside the full response's own `sql`.
               ...(path
                  ? {
                       path:
                          request.compactJson === true
                             ? pathWithoutTableSql(path)
                             : path,
                    }
                  : {}),
               executionTimeMs,
               queryCostBytes,
            }) as ApiQuery,
      );
   }

   /** Record a request a route refused before {@link getQuery} was called, so it is not the one request without a record. */
   public recordRefusal(
      environmentName: string,
      packageName: string,
      modelPath: string,
      body: { sourceName?: string; queryName?: string; query?: string },
      identity: AccessIdentity,
      error: Error,
   ): Promise<void> {
      return this.queryUseCase.recordRefusal(
         {
            environmentName,
            packageName,
            modelPath,
            sourceName: body.sourceName,
            queryName: body.queryName,
            query: body.query,
            identity,
         },
         error,
      );
   }
}
