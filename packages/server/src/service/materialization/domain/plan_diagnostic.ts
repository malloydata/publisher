// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a build plan's derivation found and could not say in the plan itself:
 * a degraded read, a source dropped with no other record, a companion that
 * did not compile ({@link PlanDiagnostic}). `plan/` never logs or counts;
 * it hands each one to its caller, which logs it with the package's name
 * and counts it under its {@link PlanFindingCode}. Plain data, so the
 * package-load worker returns them with its plan.
 */

/**
 * Each finding's code: the closed `code` label of
 * `publisher_materialization_plan_findings_total`. Adding one is a reviewed
 * change.
 */
export const PLAN_FINDING_CODES = [
   // A connection's digest was left out of the plan: it did not resolve.
   "connection_digest_skipped",
   "connection_unresolved",
   "persist_gate_unclassified",
   "persist_annotation_unparseable",
   "persist_companion_omitted",
   "persist_annotations_unread",
   "persist_projection_failed",
   "incremental_declaration_unread",
   "refused_source_unaddressable",
   "eligible_source_unaddressable",
   "cross_file_chain_failed",
   "chained_copy_omits_declarations",
   "extension_not_over_parent",
   "generated_build_failed",
   "cross_file_parent_unplanned",
   "cross_file_parent_not_rerooted",
   "cross_file_columns_differ",
   "companion_failed",
   // The whole plan failed on one model file, which this names.
   "plan_failed_on_model",
   // The declared freshness of a file's refused declarations was not read, so
   // their warnings carry `neverLive: null`.
   "refused_freshness_unread",
   "persist_columns_underived",
   "rollup_base_copy_failed",
   "rollups_from_warehouse",
   "parent_key_check_uncompiled",
   "grain_join_unchecked",
   "grain_join_check_uncompiled",
   "rollup_key_check_uncompiled",
   // A source refused because a table it reads could not be read from its
   // warehouse's catalog (`upstream_unread`).
   "upstream_unread",
   // A source left out of the plan, not refused, because this server's
   // session broker turned away the catalog read of a table it reads, which
   // has no earlier reading (`upstream_check_incomplete`).
   "upstream_check_incomplete",
   // A build did not compile over the tables of the stored sources it
   // joins, so it reads them from their origins (`joinedStored` dropped).
   "joined_side_not_rerooted",
] as const;
export type PlanFindingCode = (typeof PLAN_FINDING_CODES)[number];

/** The level its caller logs a finding at. */
export type PlanDiagnosticLevel = "debug" | "info" | "warn" | "error";

/**
 * One finding: its code, the level and message it is logged with, and the
 * log fields (no row value, SQL or driver message: an error is its code,
 * except that a generated build's compile failure also carries the first
 * line of its compile problem's message, which its refusal reason already
 * shows, and the file and line number that problem is at, never the
 * line's text).
 */
export interface PlanDiagnostic {
   code: PlanFindingCode;
   level: PlanDiagnosticLevel;
   message: string;
   fields: Record<string, unknown>;
}
