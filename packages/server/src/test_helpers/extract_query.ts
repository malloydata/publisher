// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The `ExtractQuery` a describe spec hands `describeExtractColumns`: a
 * compiled query's SQL and column shapes. Production never holds a
 * compiled query's SQL outside the three SQL modules (K-1); the extract
 * binder sends it through an inspection's metadata read instead.
 */

import { extractColumnShapes } from "../service/governance/ir/extract_query_shape";
import type { ExtractQuery } from "../service/extracts/describe_extract";

/** The ExtractQuery of `prepared`, a query's `getPreparedQuery()`. */
export function extractQueryOf(prepared: {
   getPreparedResult(): { sql: string };
}): ExtractQuery {
   return {
      sql: prepared.getPreparedResult().sql,
      columns: extractColumnShapes(prepared),
   };
}
