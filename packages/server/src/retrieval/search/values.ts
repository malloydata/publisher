// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The lookup query behind value search: "which string does the data store for
 * what the user typed?" ("Home Gardeners" -> `Home Gardeners (In-Season)` on
 * `segment_name`). It reads a dimension's distinct values with a bounded
 * `group_by` through the NORMAL query path (`QueryUseCase`, the one
 * `execute_query` runs through), so it carries the connection's
 * query-metadata layers and is cancelled with its caller. The engine's value index (../index/values_index.ts)
 * and its response step (./respond.ts) both read through it.
 *
 * Why that shape: a value is data, and data has a gate. Going through the
 * query path means the gate is enforced by the one code that already enforces
 * it. An `#(authorize)` lock the caller's givens do not pass answers
 * AccessDeniedError and the source contributes nothing. An `#(access_filter)`
 * is grafted as a `where:`, so values come only from rows the caller can see.
 * No gate logic is repeated here.
 */

import type { GivenValue } from "@malloydata/malloy";
import type { AccessIdentity } from "../../service/governance/access_record";
import {
   quotedIdentifier,
   stringLiteral,
} from "../../service/core/malloy_text";
import type { PackageLookup } from "../../service/server_root/environment_ports";
import type { Environment } from "../../service/environment/environment";
import type { Model } from "../../service/package/model";
import type { Package } from "../../service/package/package";
import type { SearchErrorDetails } from "../model/types";
import type { QuerySlots } from "../../service/query/query_concurrency";
import {
   QueryUseCase,
   REST_QUERY_OPTIONS,
   resolveCommandModel,
} from "../../usecases/query";

/**
 * The model a value lookup queries, or why there is none: `error` is the
 * account the caller reads, `cause` what the access record classifies.
 */
export type QueryModelResolution =
   | { model: Model; environment: Environment; pkg: Package }
   | { error: SearchErrorDetails; cause: unknown };

/** Resolves the model a value lookup queries (the package's `latest`). */
export type QueryModelResolver = (
   environmentStore: PackageLookup,
   environmentName: string,
   packageName: string,
   modelPath: string,
) => Promise<QueryModelResolution>;

/**
 * What a value lookup runs on: the query-slot pool it takes a slot from, and
 * the resolver of the model it queries (undefined: the query path's own). The
 * RetrievalRegistry is one.
 */
export interface ValueQueryDeps {
   readonly querySlots: QuerySlots;
   readonly queryModelResolver: QueryModelResolver | undefined;
}

/** What one lookup query returns. */
interface DistinctValues {
   values: string[];
   /** More distinct values exist than were read. */
   truncated: boolean;
}

/** One lookup query. A seam so a test can stand in for the warehouse. */
interface ValueFetchRequest {
   environmentStore: PackageLookup;
   environmentName: string;
   packageName: string;
   modelPath: string;
   source: string;
   /** The field: one name, or a record member's path, one entry per segment. */
   dimension: string | readonly string[];
   /** Distinct values to read; one more is asked for to learn whether there are more. */
   limit: number;
   /** When set, only values containing this text (case-insensitive) are read. */
   stem?: string;
   givens?: Record<string, unknown>;
   filterParams?: Record<string, string | string[]>;
   timeoutMs: number;
   /** Who asked, from the request headers, for the access record. */
   identity?: AccessIdentity;
   /** Aborted when the caller goes away: cancels the lookup. */
   clientSignal?: AbortSignal;
}

export type ValueFetcher = (
   request: ValueFetchRequest,
) => Promise<DistinctValues>;

/** Values longer than this are free text, not a category worth matching. */
const MAX_VALUE_CHARS = 200;

/** A row's value as text, or undefined for a null, a blank or free text. */
export function usableValue(raw: unknown): string | undefined {
   if (raw === null || raw === undefined) return undefined;
   const text = String(raw);
   if (text.trim() === "" || text.length > MAX_VALUE_CHARS) return undefined;
   return text;
}

/** One read of a dimension's distinct values: the query and how it is run. */
interface DistinctValueQuery {
   environmentStore: PackageLookup;
   environmentName: string;
   packageName: string;
   modelPath: string;
   source: string;
   /** The field: one name, or a record member's path, one entry per segment. */
   dimension: string | readonly string[];
   /** Rows to read; one more is asked for to learn whether there are more. */
   limit: number;
   timeoutMs: number;
   /** When set, only values containing this text (case-insensitive) are read. */
   stem?: string;
   givens?: Record<string, unknown>;
   filterParams?: Record<string, string | string[]>;
   /** Also count each value's rows (`n`) and read the most frequent first. */
   counted: boolean;
   /** Labels a refusal at the query cap; see QuerySlots.tryAcquire. */
   routeLabel: string;
   /** Who asked, from the request headers, for the access record. */
   identity?: AccessIdentity;
   /** Aborted when the caller goes away: cancels the lookup. */
   clientSignal?: AbortSignal;
   /** The system's own read (the index build): no caller, so no access record. */
   system?: boolean;
   /**
    * The index build's read of a source whose gate only splits its rows
    * (CatalogSource.partitionKey), with the givens that name the keys to read
    * (`retrieval.dimensionValues.givens`): each row carries its key as `k0`,
    * `k1`, ... in this order. The read goes through the gate like any other;
    * the stored values are served back only under the key the caller's
    * givens name.
    */
   partitionColumns?: readonly string[];
}

/** What a value-scan stem may hold: no `~` (LIKE) wildcard can appear. */
const LIKE_SAFE_STEM = /^[\p{L}\p{N}]+$/u;

/**
 * The one query that reads a dimension's distinct values: up to `limit + 1`
 * non-null values as rows of `v` (and `n` when counted), through the normal
 * query path, with the caller's givens and no `#(authorize)` bypass. The
 * value index and the query-time lookup both read through it.
 */

export async function queryDistinctValues(
   request: DistinctValueQuery,
   deps: ValueQueryDeps,
): Promise<Array<Record<string, unknown>>> {
   // The stem goes inside a `~` (SQL LIKE) pattern, where `%` and `_` are
   // wildcards that quoting does not neutralise. filterStem yields only
   // letters and digits; refuse anything else, before any model is resolved
   // or access recorded, so a direct caller cannot widen the match. The
   // quoting covers the rest.
   if (request.stem && !LIKE_SAFE_STEM.test(request.stem)) {
      throw new Error("A value-scan stem may contain only letters and digits");
   }
   if (
      request.partitionColumns?.length &&
      (!request.system || !request.givens)
   ) {
      throw new Error(
         "Only the index build reads a keyed source's values, and only with the givens that name its keys",
      );
   }
   const { queryModelResolver } = deps;
   let refusal: SearchErrorDetails | undefined;
   // Text, not a `Malloy.Query`: a query's expressions have no function call
   // or comparison, so `count()`, `lower(…)` and `!= null` cannot be built as
   // one, and a filter string is not the same case-insensitive match.
   // MALLOY-GAP(unfiled): Malloy.Query expressions for calls and comparisons (count(), lower(), != null), printed by queryToMalloy
   // Each segment of a member's path is quoted on its own:
   // `delivery.city` quoted whole is one name that does not exist.
   const dim =
      typeof request.dimension === "string"
         ? quotedIdentifier(request.dimension)
         : request.dimension.map(quotedIdentifier).join(".");
   const where = request.stem
      ? `${dim} != null and lower(${dim}) ~ ${stringLiteral(`%${request.stem}%`)}`
      : `${dim} != null`;
   // One row past the limit, to tell a full page from a truncated one.
   const limit = Math.trunc(request.limit) + 1;
   const keys = (request.partitionColumns ?? []).map(
      (column, i) =>
         `, k${i} is ${column.split(".").map(quotedIdentifier).join(".")}`,
   );
   const groupBy = `group_by: v is ${dim}${keys.join("")}`;
   const body = request.counted
      ? `where: ${where} ${groupBy} aggregate: n is count() order_by: n desc limit: ${limit}`
      : `where: ${where} ${groupBy} limit: ${limit}`;
   try {
      return await new QueryUseCase(
         request.environmentStore,
         deps.querySlots,
      ).run(
         {
            environmentName: request.environmentName,
            packageName: request.packageName,
            modelPath: request.modelPath,
            // Recorded as the source the lookup enters; the text names it.
            recordedSource: request.source,
            query: `run: ${quotedIdentifier(request.source)} -> { ${body} }`,
            filterParams: request.filterParams,
            givens: request.givens as Record<string, GivenValue> | undefined,
            clientSignal: request.clientSignal,
            timeoutMs: request.timeoutMs,
            identity: request.identity ?? {},
         },
         {
            refuseNotebook: true,
            eagerCompile: true,
            modelNotFound: REST_QUERY_OPTIONS.modelNotFound,
            resolveModel: queryModelResolver
               ? async (environmentStore, command) => {
                    const found = await queryModelResolver(
                       environmentStore,
                       command.environmentName,
                       command.packageName,
                       command.modelPath,
                    );
                    if ("error" in found) {
                       refusal = found.error;
                       throw found.cause;
                    }
                    return found;
                 }
               : resolveCommandModel,
            shape: "compact",
            // MCP sends no #(authorize) bypass, ever; nor does value search.
            honorBypassAuthorize: false,
            querySlotLabel: request.routeLabel,
            // Both callers (get_context's lookups and its value index) are MCP's.
            surface: "mcp",
            noLayersLogMessage:
               "No query-metadata layers for connection (value search)",
            system: request.system,
         },
         ({ result }) =>
            result.compactResult as unknown as Array<Record<string, unknown>>,
      );
   } catch (error) {
      if (refusal) throw new Error(refusal.message);
      throw error;
   }
}

/**
 * The lookup query: read up to `limit + 1` distinct non-null values of one
 * dimension, through the normal query path with the caller's givens.
 */
export const valueFetcherFor =
   (deps: ValueQueryDeps): ValueFetcher =>
   async (request) => {
      const rows = await queryDistinctValues(
         {
            ...request,
            counted: false,
            routeLabel: "mcp:getContext:values",
         },
         deps,
      );
      const values: string[] = [];
      for (const row of rows) {
         const text = usableValue(row.v);
         if (text !== undefined) values.push(text);
      }
      return {
         values: values.slice(0, request.limit),
         truncated: rows.length > request.limit,
      };
   };
