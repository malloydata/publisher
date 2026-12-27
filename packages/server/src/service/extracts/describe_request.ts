// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The body of `POST …/connections/{connection}/extractDescribe`, checked:
 * what a `publisher` proxy sends its remote (proxy_describe.ts). The query's
 * shape comes from the caller, so only the parts the describe may read are
 * kept: a column's Malloy text, and a table column a projection or an
 * aggregate's operand names, with a table path of name characters only. A
 * SQL source's column is dropped (its SQL would run unchecked), and with it
 * what it would have told the describe, which reads such a column as unknown
 * and says so.
 */

import type {
   ExtractColumnRef,
   ExtractDescribeColumn,
} from "../model/ir/extract_query_shape";
import { namesFile } from "../duckdb/duckdb_file_names";
import type { ExtractTarget } from "./extract_findings";

/**
 * The route's request, `ExtractDescribeRequest` in the API documents: what a
 * proxy sends, and, once checked, what the route describes.
 */
export interface ExtractDescribeRequest {
   sql: string;
   columns: readonly ExtractDescribeColumn[];
   target?: ExtractTarget;
   file?: string;
   exactCompare?: readonly string[];
   /** Whole milliseconds, at most {@link MAX_TIMEOUT_MS}. */
   timeoutMs?: number;
}

/** Most columns a request may describe. */
const MAX_COLUMNS = 10_000;
/** Longest SQL a request may carry. */
const MAX_SQL = 1_000_000;
/** Longest timeout a caller may ask for. */
const MAX_TIMEOUT_MS = 120_000;
/** A table path of name characters only: parts, dots and identifier quotes. */
const TABLE_PATH = /^[A-Za-z0-9_$.\-`"]{1,1000}$/;

function name(v: unknown, what: string): string {
   if (typeof v !== "string" || v === "" || v.length > 1000) {
      throw new Error(`${what} must be a non-empty string`);
   }
   return v;
}

/** A target in one of the plan's forms. */
function target(v: unknown): ExtractTarget {
   const t = (v ?? {}) as Record<string, unknown>;
   if (t.queryName !== undefined) {
      return { queryName: name(t.queryName, "target.queryName") };
   }
   const sourceName = name(t.sourceName, "target.sourceName or queryName");
   return t.viewName !== undefined
      ? { sourceName, viewName: name(t.viewName, "target.viewName") }
      : { sourceName };
}

function origin(v: unknown): ExtractColumnRef | undefined {
   const o = v as Partial<ExtractColumnRef> | null | undefined;
   // A file read (a path or a URL) is refused through a proxy, before any
   // file is looked at: what a remote's file path names is not this
   // package's, and a URL would make the remote fetch it.
   const tablePath = (o as { tablePath?: unknown } | null | undefined)
      ?.tablePath;
   if (typeof tablePath === "string" && namesFile(tablePath)) {
      throw new Error(
         `${tablePath} names a file: an extract's origin is never a file read through a publisher proxy`,
      );
   }
   if (
      o?.kind === "table" &&
      typeof o.tablePath === "string" &&
      TABLE_PATH.test(o.tablePath) &&
      typeof o.column === "string" &&
      o.column !== "" &&
      o.column.length <= 1000
   ) {
      return { kind: "table", tablePath: o.tablePath, column: o.column };
   }
   return undefined;
}

function shape(v: unknown): ExtractDescribeColumn {
   const s = (v ?? {}) as Record<string, unknown>;
   const projection = origin(s.projection);
   const agg = s.aggregate as { fn?: unknown; operand?: unknown } | undefined;
   const operand = agg ? origin(agg.operand) : undefined;
   const calculation = s.calculation as
      | { functions?: unknown; wrapped?: unknown }
      | undefined;
   return {
      name: name(s.name, "a column's name"),
      ...(typeof s.code === "string" && s.code.length <= 10_000
         ? { code: s.code }
         : {}),
      ...(projection ? { projection } : {}),
      ...(agg && typeof agg.fn === "string" && /^[a-z_]{1,40}$/.test(agg.fn)
         ? { aggregate: { fn: agg.fn, ...(operand ? { operand } : {}) } }
         : {}),
      ...(calculation && typeof calculation === "object"
         ? {
              calculation: {
                 functions: Array.isArray(calculation.functions)
                    ? calculation.functions
                         .filter(
                            (f): f is string =>
                               typeof f === "string" &&
                               /^[a-z_]{1,40}$/.test(f),
                         )
                         .slice(0, 40)
                    : [],
                 ...(calculation.wrapped === true
                    ? { wrapped: true as const }
                    : {}),
              },
           }
         : {}),
   };
}

/** `body` as a describe request; throws, saying why, when it is not one. */
export function extractDescribeRequestOf(
   body: unknown,
): ExtractDescribeRequest {
   const b = (body ?? {}) as Record<string, unknown>;
   if (typeof b.sql !== "string" || b.sql.trim() === "") {
      throw new Error("sql must be the extract query's SQL");
   }
   if (b.sql.length > MAX_SQL) throw new Error("sql is too long");
   if (!Array.isArray(b.columns) || b.columns.length > MAX_COLUMNS) {
      throw new Error("columns must be a list of the query's output columns");
   }
   if (
      b.exactCompare !== undefined &&
      (!Array.isArray(b.exactCompare) ||
         b.exactCompare.some((c) => typeof c !== "string"))
   ) {
      throw new Error("exactCompare must be a list of column names");
   }
   if (
      b.timeoutMs !== undefined &&
      (typeof b.timeoutMs !== "number" ||
         !Number.isFinite(b.timeoutMs) ||
         b.timeoutMs <= 0)
   ) {
      throw new Error("timeoutMs must be a positive number");
   }
   return {
      sql: b.sql,
      columns: b.columns.map(shape),
      ...(b.target !== undefined ? { target: target(b.target) } : {}),
      ...(b.file !== undefined ? { file: name(b.file, "file") } : {}),
      ...(b.exactCompare !== undefined
         ? { exactCompare: b.exactCompare as string[] }
         : {}),
      ...(b.timeoutMs !== undefined
         ? {
              timeoutMs: Math.max(
                 1,
                 Math.min(Math.floor(b.timeoutMs as number), MAX_TIMEOUT_MS),
              ),
           }
         : {}),
   };
}
