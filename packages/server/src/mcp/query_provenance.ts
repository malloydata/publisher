// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { components } from "../api";

type ApiQueryPath = components["schemas"]["QueryPath"];
/** REST's `QueryResult.servedFrom`: `database`, `extract`, `live_fallback` or null. */
type ServedFrom = components["schemas"]["QueryResult"]["servedFrom"];

type SkipReason = components["schemas"]["SkipReason"];
type MaterializationMode = components["schemas"]["MaterializationMode"];

/**
 * execute_query's copy of the REST path report (`QueryPath`): what answered,
 * and, for a live answer, the first table that could not and why. Nothing
 * else: no candidate list, no SQL, no table path. Derived only from the
 * report REST returns to the same request, so it says nothing that caller
 * could not already read there.
 */
export interface McpQueryPath {
   servedBy: {
      kind: string;
      /** `served_copy` when the served copy answered; absent otherwise. */
      via?: string;
      /** `database`; absent for a live answer. */
      tier?: "database";
      /** The table that answered (its content address); absent for a live answer. */
      tableId?: string;
      /** The package's materialization mode (`MaterializationMode`), e.g. `local` or `published`. */
      mode?: MaterializationMode;
      /**
       * On an extract answer only: the oldest `dataAsOf` among the extracts
       * the query read, so the answer is no fresher than this.
       */
      dataAsOf?: string;
   };
   /**
    * A live answer's one skipped table, and why it could not answer: the
    * queried source's own table (not a rollup) when one was skipped, else the
    * first skip REST lists.
    */
   firstSkip?: {
      reason: SkipReason;
      /** The serve verdict's reason, for a `NOT_SERVED` skip. */
      code?: string;
      message: string;
   };
}

/** What `execute_query` adds to its envelope about where the answer came from. */
export interface QueryProvenance {
   servedFrom: ServedFrom;
   /** REST's `inputsCheckedAt`. */
   inputsCheckedAt?: string;
   path?: McpQueryPath;
}

/** A skip's `detail` is for a person; past this it is cut, to keep the answer compact. */
export const MAX_SKIP_MESSAGE = 240;

/** A coded value only, as the access record keeps one (`destination_missing`). */
const SAFE_CODE = /^[a-z_]+$/;

/** What each skip reason means, for a skip that carries no detail of its own. */
const SKIP_MESSAGES: Record<SkipReason, string> = {
   NOT_BUILT: "Its table is not built for this package yet.",
   NOT_SERVED:
      "Its table answers no query, or the served copy declined this one; the package's warnings say why.",
   OPTED_OUT: "The queried source opts out of its tables with #@ -persist.",
   MISSING_FIELD: "The query reads a field the table does not hold.",
   SHAPE_MISMATCH: "The query is not the shape the stored result answers.",
   ROW_LEVEL_GATE:
      "Answering from it would bypass a row-level gate on the queried source.",
   GRAIN_TOO_COARSE:
      "The rollup's grain does not cover the query's groups or filters, or the query passes the table's source an argument other than its default.",
   TIME_ZONE: "It was built in another time zone than the query's.",
   COUNT_SEMANTICS:
      "The query has an aggregate the table cannot reproduce as the live query computes it.",
   COMPARISON_SEMANTICS:
      "The query filters, orders or groups by a string the table does not compare as its source does.",
   STALE: "It is past its freshness window.",
   READ_FAILED:
      "Reading it failed at run time, so the query was answered live.",
};

function shortened(text: string): string {
   return text.length <= MAX_SKIP_MESSAGE
      ? text
      : `${text.slice(0, MAX_SKIP_MESSAGE - 1).trimEnd()}…`;
}

/** The earliest instant among `extracts`' `dataAsOf`, as written; absent when none parses. */
function oldestDataAsOf(
   extracts: readonly { dataAsOf?: string }[],
): string | undefined {
   let oldest: { text: string; at: number } | undefined;
   for (const { dataAsOf } of extracts) {
      if (dataAsOf === undefined) continue;
      const at = Date.parse(dataAsOf);
      if (Number.isNaN(at)) continue;
      if (oldest === undefined || at < oldest.at)
         oldest = { text: dataAsOf, at };
   }
   return oldest?.text;
}

/**
 * The compact path from the REST path report. `mode` is the answering
 * package's materialization mode, read by the caller.
 *
 * The skip's message is, in order: the candidate's own `detail` (in the
 * caller's terms, never an internal error), the serve-verdict warning REST
 * gives for that table, or the reason's fixed sentence.
 */
export function compactQueryPath(
   report: ApiQueryPath,
   mode?: MaterializationMode,
): McpQueryPath {
   const { servedBy } = report;
   const compact: McpQueryPath = {
      servedBy: {
         kind: servedBy.kind,
         ...(servedBy.via !== undefined ? { via: servedBy.via } : {}),
         ...(servedBy.tier !== undefined ? { tier: servedBy.tier } : {}),
         ...(servedBy.tableId !== undefined
            ? { tableId: servedBy.tableId }
            : {}),
         ...(mode !== undefined ? { mode } : {}),
      },
   };
   if (servedBy.kind === "extract") {
      const dataAsOf = oldestDataAsOf(servedBy.extracts ?? []);
      if (dataAsOf !== undefined) compact.servedBy.dataAsOf = dataAsOf;
   }
   if (servedBy.kind !== "live") return compact;
   // REST lists rollups, then database tables, and
   // appends every `NOT_BUILT` table last, so its first skip can be a rollup
   // beside the queried source's own unbuilt table. The source's own table
   // (or the persisted view or query it calls) says more. Among rollups, one
   // skipped for MISSING_FIELD comes first: the one reason that implies the
   // rollup's grain covered the query and a field it asks for is missing.
   // Then any other rollup skip (NOT_BUILT, STALE, a gate, decided before any
   // shape check), then GRAIN_TOO_COARSE. The first of the best, in the
   // report's order. Credible's MCP ranks the same.
   const skips = report.considered.filter(
      (c) => c.outcome === "skipped" && c.reason !== undefined,
   );
   const rank = (c: (typeof skips)[number]) =>
      c.kind !== "rollup"
         ? 0
         : c.reason === "MISSING_FIELD"
           ? 1
           : c.reason === "GRAIN_TOO_COARSE"
             ? 3
             : 2;
   const skip = skips.reduce<(typeof skips)[number] | undefined>(
      (best, c) => (best === undefined || rank(c) < rank(best) ? c : best),
      undefined,
   );
   if (!skip?.reason) return compact;
   const warning = report.warnings?.find(
      (w) =>
         skip.tableId !== undefined &&
         w.tableId === skip.tableId &&
         w.code === skip.code,
   );
   compact.firstSkip = {
      reason: skip.reason,
      ...(skip.code !== undefined && SAFE_CODE.test(skip.code)
         ? { code: skip.code }
         : {}),
      message: shortened(
         skip.detail ??
            warning?.message ??
            SKIP_MESSAGES[skip.reason] ??
            "A materialized table could not answer this query.",
      ),
   };
   return compact;
}
