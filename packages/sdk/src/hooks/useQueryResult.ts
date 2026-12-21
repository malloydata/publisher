// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { QueryKey } from "@tanstack/react-query";
import { type ApiClients, useServer } from "../components/ServerProvider";
import { CHART_RESULT_QUERY_OPTIONS } from "../utils/queryClient";
import { keepPreviousData } from "@tanstack/react-query";
import { useQueryWithApiError } from "./useQueryWithApiError";

/**
 * One query against one model, as every result surface asks for it.
 *
 * A dashboard tile, a model page's named query and an embedded `QueryResult`
 * each ran a query through `executeQueryModel` with their own copy of the
 * request, their own cache key and their own loading and error states — three
 * spellings of one thing, and one of them (the model cell) had no error state
 * at all. This is the request and the key; `ResultPanel` is the states.
 */
export interface QueryRequestSpec {
   environmentName: string;
   packageName: string;
   modelPath: string;
   /** The package version the caller's URI named, when it named one. */
   versionId?: string;
   /** A named query on the model. */
   queryName?: string;
   /** A run expression: `run: source -> view`. */
   query?: string;
   sourceName?: string;
   /** The applied control values this query reads, already encoded. */
   givens?: Record<string, unknown>;
   /**
    * Run against a file or source the package's `index.malloy` hides. A host
    * sends it only for a reader who can edit the package.
    */
   includeHiddenFilesAndSources?: boolean;
}

/**
 * The cache key: every value the request is built from, in a fixed order, so
 * the key cannot drift out of step with the request. A version that reached
 * the request alone would leave two versions of one query on a single cache
 * entry, each able to serve the other's result. `useQueryWithApiError` appends
 * the server, so one key never spans two of them.
 */
export function queryResultKey(spec: QueryRequestSpec): QueryKey {
   return [
      "queryResult",
      spec.environmentName,
      spec.packageName,
      spec.versionId,
      spec.modelPath,
      spec.queryName,
      spec.query,
      spec.sourceName,
      // Re-runs when the applied values change, which is the whole point of a
      // control row.
      JSON.stringify(spec.givens ?? {}),
      // Last, and only when set, so every other key is as it was and a
      // hidden run never answers a plain one.
      ...(spec.includeHiddenFilesAndSources ? ["off-surface"] : []),
   ];
}

/** Every cached result of one model, for invalidating after the model is saved. */
export function modelResultsKey(
   spec: Pick<
      QueryRequestSpec,
      "environmentName" | "packageName" | "versionId" | "modelPath"
   >,
): QueryKey {
   return [
      "queryResult",
      spec.environmentName,
      spec.packageName,
      spec.versionId,
      spec.modelPath,
   ];
}

/**
 * The request for `spec`, cancelled by `signal`: what {@link useQueryResult}
 * sends for a tile and a `.malloynb` sends for a cell, so a result cached
 * under {@link queryResultKey} is the same answer whichever of them asked.
 */
export function requestQueryResult(
   apiClients: ApiClients,
   spec: QueryRequestSpec,
   signal?: AbortSignal,
) {
   return apiClients.models.executeQueryModel(
      spec.environmentName,
      spec.packageName,
      spec.modelPath,
      {
         queryName: spec.queryName,
         query: spec.query,
         sourceName: spec.sourceName,
         givens: spec.givens,
         versionId: spec.versionId,
      },
      spec.includeHiddenFilesAndSources ? true : undefined,
      // versionId: carried in the body.
      undefined,
      { signal },
   );
}

export function useQueryResult(
   spec: QueryRequestSpec,
   { enabled = true }: { enabled?: boolean } = {},
) {
   const { apiClients, server } = useServer();
   const key = queryResultKey(spec);
   return useQueryWithApiError({
      queryKey: key,
      // The signal cancels a run the page no longer wants: a tile whose givens
      // changed under it, or one that unmounted. react-query reverts a
      // cancelled query to its previous state rather than to an error, so an
      // abort never reaches `ResultPanel`'s failed state.
      queryFn: ({ signal }) => requestQueryResult(apiClients, spec, signal),
      enabled,
      // A change of givens is a new key, and without this the surface drops to
      // "Running…" and back: every tile on a page blanked and redrew on each
      // filter pick. The last result stays up until the new one lands, and
      // `isPlaceholderData` says it is the previous answer.
      placeholderData: (previous, previousQuery) =>
         // The previous key carries the server the wrapper appended, so this
         // one is compared with it appended too.
         previousQuery &&
         onlyGivensDiffer(previousQuery.queryKey, [...key, server])
            ? keepPreviousData(previous)
            : undefined,
      ...CHART_RESULT_QUERY_OPTIONS,
   });
}

/** Where the applied values sit in {@link queryResultKey}. */
const GIVENS_AT = 8;

/**
 * The same request but for its control values. Only then is the last answer
 * worth showing while the new one runs: a tile switched to another view, or a
 * query changed for any other reason, showed the old view's rows under the
 * new title. The wrapper appends the server; that has to match too.
 *
 * The keys must be the same length. A hidden-file run's key ends in a marker a
 * plain run's lacks, so a key that only matched the shorter one's prefix would
 * show a hidden file's rows as the answer to a plain request.
 */
export function onlyGivensDiffer(previous: QueryKey, next: QueryKey): boolean {
   return (
      previous.length === next.length &&
      previous.every((part, i) => i === GIVENS_AT || part === next[i])
   );
}

/** What a result surface holds while a query runs: hand it to `ResultPanel`. */
export type QueryResultState = ReturnType<typeof useQueryResult>;
