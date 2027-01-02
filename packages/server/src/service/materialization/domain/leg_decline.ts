// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Why a stored table does not answer a query, as its public `SkipReason`: one
 * map from each check of a serving leg ({@link DECLINES}), and one from each
 * serve verdict ({@link VERDICT_SKIP_REASONS}).
 *
 * A check is thrown as a `LegDecline` by the view, rollup and served legs, and
 * read by the router (query_router.ts, through `VariantSkipExplanation`) and
 * the path report (serve/query_path.ts). Its public reason is fixed by its
 * row, never chosen at the throw site; its code stays inside the server.
 *
 * Pure.
 */

import type { components } from "../../../api";
import type { ComparisonDecline } from "./admission";

/** A candidate's own account of why it did not answer (see the router's `Variant.explain`). */
export interface VariantSkipExplanation {
   code: string;
   callerDetail?: string;
   /**
    * The rollup leg's own decline for each rollup it tried, by the rollup's
    * synthesized source name, when it tried more than one: the path report
    * gives each rollup its own reason, and {@link code} stays the leg's
    * summary.
    */
   members?: Readonly<Record<string, Omit<VariantSkipExplanation, "members">>>;
   /**
    * The tables the decline is about, by content address, when it is about
    * some of the tables the leg read rather than all of them.
    */
   tableIds?: readonly string[];
   /**
    * A comparison decline's account: the field of the queried source, how it
    * compares, and why ({@link ComparisonDecline}), when its probe said.
    */
   comparison?: ComparisonDecline;
   /** The leg's tables could answer, and hold a field that the query reads as live does not give it. */
   differsFromLive?: true;
}

type SkipReason = components["schemas"]["SkipReason"];

/** One row of {@link DECLINES}. */
interface Decline {
   reason: SkipReason;
   yieldsToVerdict?: true;
}

/**
 * Every check a leg declines a query by, each with the public reason the path
 * report gives for it. With `yieldsToVerdict`, a serve verdict of the table,
 * when it has one, is the reason reported instead: no query is answered from
 * that table, whatever this one compares.
 *
 * - `view_shape_mismatch`, `query_shape_mismatch`: the query is not the shape
 *   the stored result answers (not a call of it, a refined call, or text that
 *   names beside the call a name the variant takes over).
 * - `rollup_row_level_gate`: a joined source's gate, which the rollup read through
 *   the join does not carry, or one admission says the answer does not keep;
 *   `served_copy_row_level_gate`, `view_row_level_gate`,
 *   `query_row_level_gate`: a gate admission says the leg's answer does not
 *   keep, which query_serving.ts fails closed.
 * - `rollup_stale`, `served_copy_stale`, `view_stale`, `query_stale`: the
 *   table the leg would read is past its freshness bound, so the query's pin
 *   leaves it out (within the bound it is read, marked stale).
 * - `rollup_not_served`, `view_not_served`: the model over the table was saved,
 *   and its save could not be read. The next query reads it again.
 * - `rollup_merged_spellings`: on Postgres or BigQuery, the rollup stores a
 *   string that reads different spellings as equal and holds one row for all
 *   of them, or one whose collation is not known.
 * - `served_copy_time_zone`: the query sets a timezone over a stored computed
 *   dimension; `served_copy_not_served`: the copy (or the queried source
 *   in it) carries a `served-copy-not-served` warning; `served_copy_opt_out`:
 *   the queried source opts out with `#@ -persist`.
 * - `served_copy_count_semantics`: the query aggregates at the grain of a
 *   join the copy answers from stored columns (an inlined join_one), which
 *   only live's join computes. `served_copy_joined_annotations`: the query
 *   returns a field of such a join that the author annotated without its
 *   notes (a view the copy compiled before its record was given them), so
 *   the table lacks the field as live returns it.
 * - `served_copy_column_left_out`: the query reads a stored column the
 *   re-root leaves out of its table's type, since no cast reads what the
 *   table holds as the source declares it.
 * - `served_copy_pair_shape`: the query aggregates a pair table (an inlined
 *   join_many, served flat) in a way that table does not reproduce exactly.
 * - `served_copy_pair_parent_only`: exact or not, a query that reads nothing
 *   through the inlined join_many reads each parent off a flag over every
 *   pair row, so the table's rows are not the parents the query counts
 *   (see pair_flat_query.ts).
 *
 * Read admission's declines (serve/read_admission.ts, deciding by the pure
 * `admitRead`), one row per leg and `AdmissionDecline`, before the gate and
 * past it alike:
 * - `<leg>_as_of_build_access`: an access decision (a gate, or a given that
 *   selects rows) would read a table stored as of its build;
 * - `<leg>_row_scope_inexact`, `<leg>_row_scope_comparison`: the source's
 *   ungated `where:` reads a column a stored table does not hold exactly, or
 *   does not compare as its source does;
 * - `<leg>_filter_comparison`: the caller's own filters compare a string a
 *   stored table does not compare as its source does (or are unread);
 * - `<leg>_result_order_comparison`: the result orders or groups by a string
 *   a stored table does not compare as its source does (or is unread).
 *
 * On every leg, an access or row-scope decline is `ROW_LEVEL_GATE`, and a
 * filter or result decline is `COMPARISON_SEMANTICS`.
 */
const DECLINES = {
   rollup_missing_field: { reason: "MISSING_FIELD" },
   rollup_count_semantics: { reason: "COUNT_SEMANTICS" },
   rollup_grain_too_coarse: { reason: "GRAIN_TOO_COARSE" },
   rollup_time_zone: { reason: "TIME_ZONE" },
   rollup_merged_spellings: { reason: "COMPARISON_SEMANTICS" },
   rollup_not_built: { reason: "NOT_BUILT" },
   rollup_stale: { reason: "STALE" },
   rollup_not_served: { reason: "READ_FAILED", yieldsToVerdict: true },
   rollup_row_level_gate: { reason: "ROW_LEVEL_GATE" },
   view_row_level_gate: { reason: "ROW_LEVEL_GATE" },
   view_missing_field: { reason: "MISSING_FIELD" },
   view_shape_mismatch: { reason: "SHAPE_MISMATCH" },
   view_not_built: { reason: "NOT_BUILT" },
   view_stale: { reason: "STALE" },
   view_not_served: { reason: "READ_FAILED", yieldsToVerdict: true },
   query_row_level_gate: { reason: "ROW_LEVEL_GATE" },
   query_missing_field: { reason: "MISSING_FIELD" },
   query_shape_mismatch: { reason: "SHAPE_MISMATCH" },
   query_not_built: { reason: "NOT_BUILT" },
   query_stale: { reason: "STALE" },
   served_copy_time_zone: { reason: "TIME_ZONE" },
   served_copy_stale: { reason: "STALE" },
   // The rollup's reason for the same rule.
   served_copy_other_arguments: { reason: "GRAIN_TOO_COARSE" },
   // As the serve verdict for a table the served copy does not re-root; the
   // `served-copy-not-served` warning says why.
   served_copy_not_served: { reason: "SERVED_COPY", yieldsToVerdict: true },
   served_copy_opt_out: { reason: "OPTED_OUT" },
   served_copy_row_level_gate: { reason: "ROW_LEVEL_GATE" },
   served_copy_count_semantics: { reason: "COUNT_SEMANTICS" },
   served_copy_joined_annotations: { reason: "MISSING_FIELD" },
   served_copy_column_left_out: { reason: "MISSING_FIELD" },
   served_copy_pair_shape: { reason: "COUNT_SEMANTICS" },
   served_copy_pair_parent_only: { reason: "COUNT_SEMANTICS" },
   // Read admission's declines, by leg.
   served_copy_as_of_build_access: {
      reason: "ROW_LEVEL_GATE",
      yieldsToVerdict: true,
   },
   served_copy_row_scope_inexact: {
      reason: "ROW_LEVEL_GATE",
      yieldsToVerdict: true,
   },
   served_copy_row_scope_comparison: {
      reason: "ROW_LEVEL_GATE",
      yieldsToVerdict: true,
   },
   served_copy_filter_comparison: {
      reason: "COMPARISON_SEMANTICS",
      yieldsToVerdict: true,
   },
   served_copy_result_order_comparison: {
      reason: "COMPARISON_SEMANTICS",
      yieldsToVerdict: true,
   },
   rollup_as_of_build_access: { reason: "ROW_LEVEL_GATE" },
   rollup_row_scope_inexact: { reason: "ROW_LEVEL_GATE" },
   rollup_row_scope_comparison: { reason: "ROW_LEVEL_GATE" },
   rollup_filter_comparison: { reason: "COMPARISON_SEMANTICS" },
   rollup_result_order_comparison: { reason: "COMPARISON_SEMANTICS" },
   view_as_of_build_access: { reason: "ROW_LEVEL_GATE" },
   view_row_scope_inexact: { reason: "ROW_LEVEL_GATE" },
   view_row_scope_comparison: { reason: "ROW_LEVEL_GATE" },
   view_filter_comparison: { reason: "COMPARISON_SEMANTICS" },
   view_result_order_comparison: { reason: "COMPARISON_SEMANTICS" },
   query_as_of_build_access: { reason: "ROW_LEVEL_GATE" },
   query_row_scope_inexact: { reason: "ROW_LEVEL_GATE" },
   query_row_scope_comparison: { reason: "ROW_LEVEL_GATE" },
   query_filter_comparison: { reason: "COMPARISON_SEMANTICS" },
   query_result_order_comparison: { reason: "COMPARISON_SEMANTICS" },
} as const satisfies Record<string, Decline>;

type LegDeclineCode = keyof typeof DECLINES;

/** The reasons a leg can decline with: what the route metric counts. */
export type DeclineReason = (typeof DECLINES)[LegDeclineCode]["reason"];

/**
 * Why a stored source's table answers no query (`ServeVerdict.reason`), each
 * with the public reason the path report gives a skip of that table.
 */
export const VERDICT_SKIP_REASONS = {
   /**
    * The manifest that may name its table could not be read, so whether it is built
    * is not known here (`awaiting_build`, until it is read).
    */
   manifest_unread: "NOT_BUILT",
   /** The plan refused to build it (the eligibility gate). */
   refused: "REFUSED",
   /** Nothing on the package's published surface reaches it. */
   unreachable: "UNREACHABLE",
   /** Every entry point over it carries a row-level gate its table cannot keep. */
   row_level_gate: "ROW_LEVEL_GATE",
   /**
    * Its table is past its freshness bound (`freshness.max`, or twice the
    * window), so it has lost its binding. The code keeps its name; within
    * the bound a table serves, marked stale on the path report.
    */
   stale: "STALE",
   /** Database, on a connection whose type creates no tables. */
   connection_cannot_hold_table: "CONNECTION_CANNOT_HOLD_TABLE",
   /**
    * A `#(materialize)` source, which only the served copy reads, and no
    * model file of the package has a served copy (every one is a notebook or
    * a report): the same name `RefusedSource.reason` gives the case.
    */
   materialization_off: "MATERIALIZATION_OFF",
   /**
    * A table whose manifest entry carries no column contract (built before
    * contracts were recorded, or by a worker that predates them): never
    * served from. Non-terminal: a rebuild fixes it, and its source counts as
    * stale until then, so the next build rebuilds it in full.
    */
   contract_missing: "CONTRACT_MISSING",
   /**
    * A table that no longer matches the column contract its build recorded
    * (a column gone, retyped, or recollated since, or, for a source a build
    * substitutes, its source now declaring another type): never served from
    * until a rebuild. Non-terminal: a rebuild fixes it.
    */
   incompatible: "INCOMPATIBLE",
   /**
    * A source the served copy reads (a `#(materialize)` one, or a `#@ persist`
    * one), bound, but no model's compiled served copy reads its table;
    * `notServedIn` names each model and its `served-copy-not-served`
    * reasons.
    */
   served_copy: "SERVED_COPY",
} as const satisfies Record<string, SkipReason>;

export type ServeVerdictReason = keyof typeof VERDICT_SKIP_REASONS;

/** The served copy's own codes. */
export type ServedCopyDeclineCode = Extract<
   LegDeclineCode,
   `served_copy_${string}`
>;

/** The leg a code belongs to, by its prefix. */
type DecliningLeg = "rollup" | "view" | "query" | "served_copy";

/** Why a leg declines, in the caller's terms, for a table that is lost (`Snapshot.lost`). */
export const LOST_DETAIL = "the table is not where its connection points";

/**
 * A leg that did not answer one query: expected, so logged quietly. Its
 * `reason` is the public reason the path report gives for it.
 */
export class LegDecline extends Error {
   readonly reason: SkipReason;
   /** Decided from the query's shape alone, before compiling against it. */
   readonly shapeCheck: boolean;
   /**
    * For the rollup leg's summary decline: each rollup it tried, by its
    * synthesized source name, with that rollup's own decline.
    */
   readonly members?: ReadonlyMap<string, LegDecline>;
   /** See {@link VariantSkipExplanation.tableIds}. */
   readonly tableIds?: readonly string[];
   /** See {@link VariantSkipExplanation.comparison}. */
   readonly comparison?: ComparisonDecline;
   /** See {@link VariantSkipExplanation.differsFromLive}. */
   readonly differsFromLive?: true;

   constructor(
      readonly code: LegDeclineCode,
      /** In the caller's own terms, safe to show: never a table name. */
      readonly callerDetail?: string,
      options: {
         shapeCheck?: boolean;
         /** For logs only, when it says more than the caller's detail. */
         message?: string;
         members?: ReadonlyMap<string, LegDecline>;
         tableIds?: readonly string[];
         comparison?: ComparisonDecline;
         differsFromLive?: true;
      } = {},
   ) {
      super(options.message ?? callerDetail ?? code);
      if (options.members && options.members.size > 0) {
         this.members = options.members;
      }
      if (options.tableIds && options.tableIds.length > 0) {
         this.tableIds = options.tableIds;
      }
      if (options.comparison) this.comparison = options.comparison;
      if (options.differsFromLive) this.differsFromLive = true;
      this.reason = DECLINES[code].reason;
      this.shapeCheck = options.shapeCheck ?? false;
   }

   get leg(): DecliningLeg {
      return this.code.startsWith("rollup_")
         ? "rollup"
         : this.code.startsWith("view_")
           ? "view"
           : this.code.startsWith("query_")
             ? "query"
             : "served_copy";
   }
}

/** Whether `error` is a decline of `leg`. */
export function isDeclineOf(
   error: unknown,
   leg: DecliningLeg,
): error is LegDecline {
   return error instanceof LegDecline && error.leg === leg;
}

/** The row of a decline the router recorded by code. */
export function declineOfCode(
   code: string | undefined,
): (Decline & { reason: DeclineReason }) | undefined {
   return code !== undefined && Object.hasOwn(DECLINES, code)
      ? DECLINES[code as LegDeclineCode]
      : undefined;
}

/**
 * `summary`, the leg's one decline, carrying `members`, each tried rollup's
 * own: a fresh decline, so a shared instance is never changed.
 */
export function withMemberDeclines(
   summary: LegDecline,
   members: ReadonlyMap<string, LegDecline>,
): LegDecline {
   if (members.size === 0) return summary;
   return new LegDecline(summary.code, summary.callerDetail, {
      shapeCheck: summary.shapeCheck,
      message: summary.message,
      members,
      ...(summary.comparison ? { comparison: summary.comparison } : {}),
      ...([summary, ...members.values()].some((m) => m.differsFromLive)
         ? { differsFromLive: true as const }
         : {}),
   });
}

/** A decline's {@link VariantSkipExplanation}, its members' included. */
export function explanationOfDecline(
   decline: LegDecline,
): VariantSkipExplanation {
   const one = (d: LegDecline) => ({
      code: d.code,
      ...(d.callerDetail ? { callerDetail: d.callerDetail } : {}),
      ...(d.comparison ? { comparison: d.comparison } : {}),
      ...(d.differsFromLive ? { differsFromLive: true as const } : {}),
      ...(d.tableIds ? { tableIds: d.tableIds } : {}),
   });
   return {
      ...one(decline),
      ...(decline.members
         ? {
              members: Object.fromEntries(
                 [...decline.members].map(([name, d]) => [name, one(d)]),
              ),
           }
         : {}),
   };
}
