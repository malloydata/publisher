// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The lookup query behind value search: "which string does the data store for
 * what the user typed?" ("Home Gardeners" -> `Home Gardeners (In-Season)` on
 * `segment_name`). It reads a dimension's distinct values with a bounded
 * `group_by` through the NORMAL query path (`Model.runQuery`, the call
 * `execute_query` makes). The engine's value index (../index/values_index.ts)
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
import {
   type AccessIdentity,
   type QueryAudit,
   runUnrecorded,
   withAccessRecord,
} from "../../service/access_record";
import { quotedIdentifier, stringLiteral } from "../../service/malloy_text";
import type { PackageLookup } from "../../service/environment_ports";
import { QueryPrivileges } from "../../service/model_query_request";
import { runWithQueryTimeout } from "../../query_timeout";
import { ModelNotFoundError } from "../../errors";
import type { Environment } from "../../service/environment";
import type { Model } from "../../service/model";
import type { Package } from "../../service/package";
import { VersionRef } from "../../service/identity";
import { resolveQueryModel } from "../../service/run_model_query";
import type { SearchErrorDetails } from "../model/types";
import type { QuerySlots } from "../../query_concurrency";

/**
 * The model a value lookup queries, or why there is none: `error` is the
 * account the caller reads, `cause` what the access record classifies.
 */
export type QueryModelResolution =
   | { model: Model; environment: Environment; pkg: Package }
   | { error: SearchErrorDetails; cause: unknown };

/** Resolves the model a value lookup queries: `version`, or the package's `latest` when absent. */
export type QueryModelResolver = (
   environmentStore: PackageLookup,
   environmentName: string,
   packageName: string,
   modelPath: string,
   version?: VersionRef,
) => Promise<QueryModelResolution>;

/**
 * What a value lookup runs on: the query-slot pool it takes a slot from, and
 * the resolver of the model it queries (undefined: the plain resolver). The
 * RetrievalRegistry is one.
 */
export interface ValueQueryDeps {
   readonly querySlots: QuerySlots;
   readonly queryModelResolver: QueryModelResolver | undefined;
}

/**
 * The resolver with no adapter installed: a failure is its own error, unworded.
 * The composition root gives the RetrievalRegistry the MCP tools' resolver, whose
 * refusal is worded the way execute_query words it, because a value lookup's
 * refusal reaches the agent in a get_context warning.
 */
const plainQueryModelResolver: QueryModelResolver = async (
   environmentStore,
   environmentName,
   packageName,
   modelPath,
   version,
) => {
   const { environment, pkg, model } = await resolveQueryModel(
      environmentStore,
      { environmentName, packageName, modelPath, version },
   );
   if (!model || model.getType() === "notebook") {
      throw new ModelNotFoundError(
         `model '${modelPath}' in package '${packageName}' for environment '${environmentName}' not found`,
      );
   }
   await model.getModel();
   return { model, environment, pkg };
};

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
   /**
    * The version the lookup reads: the one the request's package index was
    * built from, so a `latest` that moves mid-call cannot mix two versions
    * in one answer. Absent: the package's `latest` when the lookup runs.
    */
   version?: VersionRef;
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
   /** The version to read; absent: the package's `latest` (see ValueFetchRequest.version). */
   version?: VersionRef;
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
   let refusal: SearchErrorDetails | undefined;
   const queryModelResolver =
      deps.queryModelResolver ?? plainQueryModelResolver;
   try {
      const run = async (audit: QueryAudit) => {
         const found = await queryModelResolver(
            request.environmentStore,
            request.environmentName,
            request.packageName,
            request.modelPath,
            request.version,
         );
         if ("error" in found) {
            refusal = found.error;
            throw found.cause;
         }
         const version = found.pkg.getVersionId();
         if (version) audit.version = version;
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
         const query = `run: ${quotedIdentifier(request.source)} -> { ${body} }`;
         // The index build sends one set of givens to every model in the
         // package, and Malloy refuses a given the model does not declare, so
         // each model gets only its own. A caller's givens go as sent.
         const givens = request.system
            ? declaredOnly(request.givens, found.model.getGivens())
            : request.givens;
         const slot = deps.querySlots.tryAcquire(request.routeLabel);
         try {
            const { compactResult } = await runWithQueryTimeout(
               (signal) =>
                  found.model.runQuery(
                     audit,
                     {
                        query,
                        filterParams: request.filterParams,
                        givens: givens as
                           | Record<string, GivenValue>
                           | undefined,
                        abortSignal: signal,
                        responseShape: "compact",
                     },
                     // MCP sends no #(authorize) bypass, ever; nor does value search.
                     QueryPrivileges.none,
                  ),
               request.timeoutMs,
            );
            return compactResult as unknown as Array<Record<string, unknown>>;
         } finally {
            slot.release();
         }
      };
      return request.system
         ? await runUnrecorded(run)
         : await withAccessRecord(
              {
                 environment: request.environmentName,
                 package: request.packageName,
                 modelPath: request.modelPath,
                 requestedSource: request.source,
                 adHoc: true,
                 ...request.identity,
              },
              undefined,
              run,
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

/** `givens` cut to the ones `declared` names; undefined when none are left. */
function declaredOnly(
   givens: Record<string, unknown> | undefined,
   declared: ReadonlyArray<{ name?: string }>,
): Record<string, unknown> | undefined {
   if (!givens) return undefined;
   const names = new Set(declared.map((g) => g.name));
   const kept = Object.entries(givens).filter(([name]) => names.has(name));
   return kept.length > 0 ? Object.fromEntries(kept) : undefined;
}
