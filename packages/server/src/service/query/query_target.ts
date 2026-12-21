// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { InvalidQueryRequestError } from "../../errors";
import type { QueryRequest } from "./model_query_request";

/**
 * What one query request runs: ad-hoc Malloy text, a view on a source, or a
 * model-level named query. Every transport and every stage reads the kind
 * from {@link queryTargetOf}, so a request means the same thing everywhere.
 */
export type QueryTarget =
   | { kind: "adhoc"; query: string }
   | { kind: "view"; sourceName: string; queryName: string }
   | { kind: "named_query"; queryName: string };

const ONE_OF =
   "Send `query` alone, or `queryName` (with `sourceName` for a view) without `query`.";

/**
 * The request's target, or a 400 naming the field that does not belong:
 * ad-hoc text names its own source and view, so a `sourceName` or
 * `queryName` beside it is refused rather than dropped or guessed at.
 */
export function queryTargetOf(
   request: Pick<QueryRequest, "query" | "sourceName" | "queryName">,
): QueryTarget {
   const { query, sourceName, queryName } = request;
   if (query) {
      const stray = [
         ...(sourceName ? ["`sourceName`"] : []),
         ...(queryName ? ["`queryName`"] : []),
      ];
      if (stray.length > 0) {
         throw new InvalidQueryRequestError(
            `${stray.join(" and ")} cannot be sent with \`query\`: ad-hoc Malloy text names its own source and view. ${ONE_OF}`,
         );
      }
      return { kind: "adhoc", query };
   }
   if (queryName) {
      return sourceName
         ? { kind: "view", sourceName, queryName }
         : { kind: "named_query", queryName };
   }
   throw new InvalidQueryRequestError(
      sourceName
         ? `\`sourceName\` needs a \`queryName\` to name the view to run. ${ONE_OF}`
         : `The request names nothing to run. ${ONE_OF}`,
   );
}

/** Whether the request is ad-hoc text by {@link queryTargetOf}'s rule; false when it is malformed. */
export function isAdHocRequest(
   request: Pick<QueryRequest, "query" | "sourceName" | "queryName">,
): boolean {
   try {
      return queryTargetOf(request).kind === "adhoc";
   } catch {
      return false;
   }
}
