// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The build plan's `neverLive` marker: on a `PersistSourcePlan` or a
 * `refusedSources[]` entry, that the table is the only answer its readers
 * get (an extract's), so a host never plans or serves it with a live
 * fallback. Absent means false.
 *
 * Derived from the entry's resolved `freshness.fallback`, never from its
 * kind ({@link neverLiveOf}): every entry declared `refuse` (but one refused
 * because its connection can hold no table, which answers live), and every
 * extract's, planned or refused (docs/extracts.md, "The build plan"), since
 * an extract resolves to `refuse`. Every serving surface fails
 * an extract's readers closed (the query routes, MCP, compile_model,
 * reports and notebooks, the served copy and its variants, discovery, the
 * package-scoped raw-SQL and introspection routes, and extract builds),
 * so a host's fleet gate may key on the release that carries this. Never
 * on an entry that caches a live source.
 *
 * Pure.
 */

import type { RefusedReason } from "./types";

/** The wire field for an entry whose table is never live (`neverLive`), or nothing for a cache of a live source. */
function neverLiveField(neverLive: boolean): { neverLive?: true } {
   return neverLive ? { neverLive: true } : {};
}

/**
 * The `neverLive` field of a plan entry, derived from its resolved freshness,
 * never from its kind: `true` when its fallback refuses a live answer
 * (`refuse`). An extract resolves to
 * {@link EXTRACT_FALLBACK}, fixed, so every extract carries it. The one call
 * every plan entry and refused source takes.
 */
export function neverLiveOf(
   freshness: { fallback?: string | null } | null | undefined,
): { neverLive?: true } {
   const fallback = freshness?.fallback;
   return neverLiveField(fallback === "refuse");
}

/**
 * The fallback an extract (and, later, an ingest) resolves to: it has no
 * warehouse to answer from. Its author may not write one on `#(extract)`.
 */
export const EXTRACT_FALLBACK = "refuse" as const;

/** What a source declared `refuse` gets while it is refused for a reason. */
type UnderRefuse =
   /** Its queries run as if nothing were declared: live, or from the extract. */
   | "answered"
   /** 409 SOURCE_REFUSED: why no build is planned, in one sentence that names nothing of the model. */
   | {
        why: string;
        /** A later plan can clear it with no change to the model. */
        clears?: true;
     };

const reads = (what: string) => ({
   why: `its result ${what}, so one table cannot hold it for every query.`,
});

/**
 * Every refusal reason, with what it does to a source, view or named query whose
 * `freshness.fallback` is `refuse`: held refused, but for a connection that can hold
 * no table, and an extract's reader. A new reason does not compile until it is decided
 * here. A rollup's refusal is not decided by it ({@link heldRefused}).
 */
export const UNDER_REFUSE: Readonly<Record<RefusedReason, UnderRefuse>> = {
   connection_cannot_hold_table: "answered",
   extract_finding: "answered",
   extract_reader_stored: "answered",
   address_unresolved: { why: "its table has no address.", clears: true },
   upstream_unread: {
      why: "the columns of a table it reads could not be read from the database's catalog.",
      clears: true,
   },
   reads_given: reads("reads a given"),
   inherited_where_with_given: reads("depends on a given that it inherits"),
   given_where_over_unstored_field: reads(
      "is filtered by a given over a field that the table does not store",
   ),
   env_reference: reads("reads a setting of the server's environment"),
   current_time: reads("reads the current time"),
   time_zone: reads("depends on a time zone"),
   free_parameter: { why: "it has a parameter with no value." },
   bound_invocation_unkeyable: {
      why: "it extends a source that is called with a parameter, and such a build has no address.",
   },
   merge_key_scope_unresolved: {
      why: "the rows that its merge_key= covers cannot be told from the stored columns.",
   },
   authorize: { why: "an access rule on it cannot be kept over a table." },
   access_filter: { why: "a row filter on it cannot be kept over a table." },
   managed_author_sql: {
      why: "it runs SQL that its author wrote, and its connection builds only what Malloy generates.",
   },
   empty_storage: { why: "it names no place for its table." },
   needs_qualified_name: {
      why: "its table's name gives no dataset or schema.",
   },
   container_not_found: {
      why: "the schema or dataset for its table does not exist.",
   },
   cross_connection_location: {
      why: "its table and what it reads are in different locations.",
   },
   managed_build_destination_ambiguous: {
      why: "more than one storage destination could hold its table.",
   },
   table_name_collision: { why: "another table has the same name." },
   build_name_collision: {
      why: "the name that its build needs is taken in the model.",
   },
   partial_name_collision: {
      why: "two of its stored columns would have the same name.",
   },
   column_name_case_collision: {
      why: "two of its columns have names that differ only in case.",
   },
   incremental_unsupported: {
      why: "its database or its definition does not allow the incremental refresh that it declares.",
   },
   materialization_off: { why: "materialization is turned off for it." },
   multi_line_annotation: {
      why: "its annotation is written on more than one line.",
   },
   run_target_unsupported: {
      why: "the source that the query runs on cannot be built from where the query is written.",
   },
   nested_result: { why: "its result has a nested table." },
   inherited_persist: { why: "it only inherits the declaration." },
   inline_unsupported: { why: "a join that it stores cannot be stored." },
   no_stored_columns: { why: "it has no column that a table can store." },
   generated_build_failed: { why: "the model of its build does not compile." },
   hidden_field: { why: "it stores a field that is not public." },
   unreadable_measure: { why: "a measure that it stores cannot be read." },
   join_not_in_grain: { why: "a join that it reads is not in its grain." },
   upstream_table_unusable: {
      why: "it is built from a stored table that is not built, or that it cannot read.",
   },
   stored_join_cycle: {
      why: "stored sources join each other in a circle, so none can be built first.",
   },
   dot_directory: {
      why: "it is declared in a file under a directory whose name begins with a dot.",
   },
};

/** Whether no later plan makes a table for what is refused for `reason`, as its model is written. */
export function neverPlanned(reason: RefusedReason): boolean {
   const under = UNDER_REFUSE[reason];
   return under === "answered" || !under.clears;
}

/** The reasons that hold a refused rollup, whatever its base, each cleared by a later plan. */
const HOLDS_ROLLUP: ReadonlySet<string> = new Set([
   "address_unresolved",
   "upstream_unread",
]);

/**
 * Whether `refused`, a refused source, view or named query, is held refused (409
 * SOURCE_REFUSED, `load-table-unbuilt`) rather than answered as if nothing were
 * declared: its fallback is `refuse`, and {@link UNDER_REFUSE} holds its reason. One
 * whose freshness the plan could not read is not held. A refused rollup is for the
 * two reasons above, and where the plan holds it (`PackagePlan.heldRollups`).
 */
export function heldRefused(
   refused: {
      reason: string;
      tier?: string;
      origin?: string;
      extractFinding?: unknown;
      freshness?: { fallback?: string | null } | null;
      neverLive?: boolean;
   },
   isHeldRollup = false,
): boolean {
   if (refused.tier === "extract" || refused.extractFinding !== undefined) {
      return false;
   }
   const declared = neverLiveOf(refused.freshness).neverLive === true;
   if (refused.origin === "rollup") {
      return isHeldRollup || (declared && HOLDS_ROLLUP.has(refused.reason));
   }
   const under = UNDER_REFUSE[refused.reason as RefusedReason];
   // A reason of another release is held too: `refuse` never runs live.
   return under !== "answered" && (declared || refused.neverLive === true);
}

/**
 * A held refusal's message: its finding said what answers it live, which a held
 * refusal never is. One that a later plan clears says so.
 */
export function heldMessage({
   reason,
   message,
}: {
   reason: string;
   message: string;
}): string {
   const never = "never answered live (its freshness.fallback is refuse)";
   return (
      HOLDS_ROLLUP.has(reason)
         ? message.replace(
              /, so (?:the (?:source|view) is served|the query is answered|it is (?:served|answered)|its measures are answered) live:/,
              ", so queries on it are refused until a plan addresses it (its " +
                 "freshness.fallback is refuse):",
           )
         : message
   )
      .replace(/ \(refused, when its freshness\.fallback is refuse\)/g, "")
      .replace(/\b(is|are) (?:answered|served) live\b/g, `$1 ${never}`)
      .replace(/\bit answers live\b/g, `it is ${never}`);
}
