// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the conformance fixture's `extract` variant expects of a shape or a
 * query that is not answered from its extract exactly as live answers it
 * (extract_conformance.component.spec.ts): a refusal the extracts contract
 * requires (docs/extracts.md), or a known bug, whose tests run as
 * `test.failing` so they turn red when the bug is fixed and the
 * expectation has to go.
 */

/** The origins the variant runs on. */
export type ExtractOrigin = "duckdb" | "postgres";

/**
 * A known bug, and what it answers today: the exact text the variant's
 * check reports for a query (its `failure()`), or a substring of the load
 * error for a shape that does not load, on every origin or per origin. With
 * `today`, the test asserts today's wrong output, so a fix, or a change to
 * another wrong output, turns it red; without it, it runs as `test.failing`.
 */
export interface KnownBug {
   bug: string;
   today?: string | Partial<Record<ExtractOrigin, string>>;
}

/** What `bug` answers today on `origin`, if recorded. */
export function todayOn(
   bug: KnownBug | undefined,
   origin: ExtractOrigin,
): string | undefined {
   const today = bug?.today;
   return typeof today === "string" ? today : today?.[origin];
}

export interface ExtractExpect {
   /**
    * The extract package's load fails, its error holding this text: on every
    * origin, or per origin (an origin left out loads).
    */
   refusal?: string | Partial<Record<ExtractOrigin, string>>;
   /** Why the refusal is the contract's, in its words. */
   reason?: string;
   /** A known bug keeps the shape from loading. */
   bug?: KnownBug;
}

/** The refusal `expect` names on `origin`, if any. */
export function refusalOn(
   expect: ExtractExpect | undefined,
   origin: ExtractOrigin,
): string | undefined {
   const refusal = expect?.refusal;
   return typeof refusal === "string" ? refusal : refusal?.[origin];
}

/**
 * Bug: a truncated output (`order_date.month`, `created_at.hour`) is read
 * back from the copy without its timeframe (`{date_type}` where live gives
 * `{date_type, timeframe: month}`), whatever the target's form.
 */
export const EXTRACT_TIMEFRAME_LOST =
   "bug: a truncated column read from an extract loses its timeframe";

/**
 * Bug: annotations on the copied query's output fields (`#(doc)`,
 * `# label`, `# percent`, `# currency`) are dropped when a query-shaped
 * source target is read by a later query, or a view target is called (a
 * named-query target keeps them), and the `#(malloy)` calculation marker on
 * an aggregate output is dropped on every target form.
 */
export const EXTRACT_ANNOTATIONS_DROPPED =
   "bug: output-field annotations are dropped on a query-shaped source or view target";

/**
 * Bug: `#(classification)` on the copied query's output fields does not
 * reach the copy's columns, so a `#(carries)` ceiling on the target finds
 * them unclassified and the package fails to load, where live loads.
 */
export const EXTRACT_CLASSIFICATION_DROPPED =
   "bug: classifications do not reach the copy, so a #(carries) package fails to load";

/**
 * Bug: `#(extract)` directly on a `duckdb.sql(...)` source in a file that
 * imports nothing fails the load with `extract-invalid` ("declares an
 * extract the package's load did not bind"), where docs/extracts.md copies
 * it as `duckdb.sql(...) -> { select: * }`.
 */
export const EXTRACT_SQL_SOURCE_UNBOUND =
   'bug: #(extract) on a duckdb.sql(...) source fails the load with "did not bind"';

/**
 * Bug: a called view target answers with its output fields in another order
 * than live's (the stored table's), its rows otherwise equal.
 */
export const EXTRACT_VIEW_OUTPUT_ORDER =
   "bug: a view target's output fields come back in another order than live's";

/**
 * Bug: `#(column) compare="exact"` written before a `select:` statement, the
 * form docs/extracts.md shows, is not read, so the extract is refused
 * extract-collation-unacknowledged; written before the field it is read.
 */
export const EXTRACT_STATEMENT_COMPARE_UNREAD =
   'bug: #(column) compare="exact" before a select: statement is not read';

/**
 * Bug: a refinement of a named-query target that does not compile against
 * its copy fails with Malloy's compile error ("'amount' is not defined"),
 * not 400 EXTRACT_REFINEMENT_REFUSED naming what it needs.
 */
export const EXTRACT_REFINEMENT_COMPILE_ERROR =
   "bug: a refinement the copy cannot compile fails with a compile error, not EXTRACT_REFINEMENT_REFUSED";

/**
 * Bug: a DuckDB `TIMESTAMP_NS` column, which docs/extracts.md maps to
 * `TIMESTAMP` (a build meeting a digit past the microsecond failing
 * extract-precision-lost), reaches the extract as `sql native` and fails the
 * load extract-type-unmapped.
 */
export const EXTRACT_TIMESTAMP_NS_UNMAPPED =
   "bug: a DuckDB TIMESTAMP_NS fails the load extract-type-unmapped instead of mapping to TIMESTAMP";

/**
 * Bug: an origin column that is an array or a record (a DuckDB list or
 * struct), which docs/extracts.md copies, fails the load
 * extract-type-unmapped ("is array on duckdb; no DuckDB type holds it
 * exactly"): the type predictor (`duckdbTypeOf`, extract_columns.ts) has no
 * array or record case, the same gap as a `TIMESTAMP_NS`.
 */
export const EXTRACT_ARRAY_COLUMN_UNMAPPED =
   "bug: an origin array or record column fails the load extract-type-unmapped";

/** Malloy's cross-connection rule, between an extract and its origin. */
export const CROSS_CONNECTION =
   "an extract reads on the managed connection, so a warehouse source joined to it, or joined into its extension, is refused by Malloy's cross-connection rule (docs/extracts.md, Joining extracts from two connections)";

/** `extract-not-query`, on a source declared by refinement. */
export const NOT_QUERY =
   "a source written as a refinement copies its head as a query, and a head whose definition holds what a copy of its rows cannot carry (a primary_key, measures, views, a timezone) fails the load (extract-not-query; docs/extracts.md, Targets)";

/** `extract-type-unmapped`, on a `nest:` result. */
export const NESTED_REFUSED =
   "a nest: result in an extract's target is refused (extract-type-unmapped; docs/extracts.md, Origins)";
