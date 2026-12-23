// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Centralized telemetry for materialization builds.
 *
 * Operators need to answer "are builds completing, how long do they take, and
 * where are they failing?" without grepping logs. The run counter and the
 * run-duration histogram both carry `mode` (`auto`|`orchestrated`) and
 * `outcome` (`success`|`partial`|`failed`|`cancelled`|`swept`), so a dashboard can
 * render auto-run vs orchestrated latency side by side, and a failed run's
 * time apart from a successful one's.
 *
 * Instruments are created lazily for the same reason as {@link ./query_cap_metrics}:
 * one created before `setGlobalMeterProvider` binds to a NoOp meter
 * (https://github.com/open-telemetry/opentelemetry-js/issues/3505).
 */

import {
   type TableKind,
   TIERS,
} from "./service/materialization/domain/vocabulary";
import {
   lazyCounter,
   lazyHistogram,
   lazyInstrument,
   publisherMeter,
   resetInstrumentsForTesting,
} from "./telemetry";
import type { components } from "./api";
import type {
   BindDeclineReason,
   ServedCopyProblemReason,
} from "./service/materialization/domain/source_decline";
import { INCOMPATIBLE_CODES } from "./service/materialization/domain/column_contract";
import {
   OMITTED_SOURCE_REASONS,
   type OmittedSourceReason,
} from "./service/materialization/domain/omitted_sources";
import {
   PLAN_FINDING_CODES,
   type PlanFindingCode,
} from "./service/materialization/domain/plan_diagnostic";
import { LEGS, type Leg } from "./service/materialization/domain/vocabulary";
import { assertTestSeam } from "./test_seam";

/**
 * Every label below is a closed union whose values are listed in a const array
 * (the telemetry specification in docs/materialization-v2-plan.md), so a spec can
 * enumerate each one and adding a value is a reviewed change. No instrument
 * here carries a package, environment, source, model, table, destination,
 * connection or query label, and none is filled from a runtime string.
 */
export const MATERIALIZATION_MODES = ["auto", "orchestrated"] as const;

/**
 * A label filled from a value the code does not type closed: the value when
 * `list` names it, else `other`, so a new value is counted, under `other`,
 * until it is added to the list (a reviewed change).
 */
export function closedLabel<T extends string>(
   list: readonly T[],
   value: string,
): T | "other" {
   return (list as readonly string[]).includes(value) ? (value as T) : "other";
}

/**
 * `publisher_annotation_findings_total{code}`: the coded findings on authored
 * annotations a package load counts, every other code counted `other`. A
 * spec derives the codes from their producers (the annotation readers and
 * plan/), so a code added there fails until it is listed here.
 */
export const ANNOTATION_FINDING_CODES = [
   // An invalid annotation, which fails the load.
   "persist-invalid",
   "persist-unparseable",
   "persist-unknown-key",
   "persist-retired",
   "persist-retired-key",
   "persist-view-invalid",
   "persist-view-unparseable",
   "persist-query-invalid",
   "persist-query-unparseable",
   "materialize-invalid",
   "materialize-unparseable",
   "materialize-unknown-key",
   "materialize-retired-key",
   "materialize-view-invalid",
   "materialize-view-unparseable",
   "materialize-query-invalid",
   "materialize-query-unparseable",
   "rollup-invalid",
   "rollup-unparseable",
   "rollup-unknown-key",
   "rollup-unknown-grain",
   "rollup-not-mergeable",
   "rollup-not-a-measure",
   "rollup-retired-key",
   "preaggregate-retired",
   "materialization-near-miss",
   // A note its reader cannot read as written (annotation decision D1).
   "classification-unparseable",
   "classification-multi-declaration",
   "secure-bad-value",
   "dbmeta-bad-value",
   "materialize-multi-declaration",
   "rollup-multi-declaration",
   "column-bad-value",
   "extract-bad-value",
   "materialize-bad-value",
   "persist-bad-value",
   "rollup-bad-value",
   "given-control-bad-value",
   "given-control-misplaced",
   "drill-misplaced",
   "artifact-misplaced",
   "givens-misplaced",
   // A note on an owned route where it does not attach, written before a
   // field statement, or that does not parse (annotation_placement.ts).
   "access-filter-invalid",
   "authorize-invalid",
   "carries-invalid",
   "classification-invalid",
   "dbmeta-invalid",
   "dbmeta-unparseable",
   "dbmeta-unknown-key",
   "doc-invalid",
   "extract-invalid",
   "index-invalid",
   "index-values-retired",
   "index-unparseable",
   "index-unknown-key",
   "index-retired-key",
   "markdown-invalid",
   "markdown-misplaced",
   "secure-invalid",
   "annotation-walk-incomplete",
   "column-unparseable",
   "column-unknown-key",
   "column-invalid",
   "agent-hidden-invalid",
   "filters-invalid",
   "filter-invalid",
   "filter-unparseable",
   "filter-unknown-key",
   "text-retired",
   // A retired description spelling on a given: `#(doc)` is the one.
   "description-deprecated",
   "dbt-retired",
   "ingest-retired",
   "given-control-unknown-key",
   "dashboard-unknown-key",
   "drill-unknown-key",
   // A model file's `## freshness`, no longer read (freshness v1).
   "freshness-key-unknown",
   // A valid annotation not built here.
   "persist-not-built",
   "persist-view-not-built",
   "persist-query-not-built",
   "materialize-not-built",
   "materialize-view-not-built",
   "materialize-query-not-built",
   "rollup-not-built",
   "materialization-table-collision",
   // Advisories, which build.
   "materialize-pair-full-refresh",
   "materialize-inline-column-live",
   "materialize-extension-full-refresh",
   "materialize-extension-keeps-moved-rows",
   "incremental-no-merge-key",
   "deprecated-agent-hidden",
   "deprecated-filters",
   "deprecated-filter",
   "annotation-near-miss",
   "annotation-access-near-miss",
   "annotation-rule-in-text",
   "agent-hidden-deprecated",
   "annotation-malformed-route",
   "annotation-gate-near-miss",
   "annotation-old-key-form",
   "annotation-deleted-key-reset",
   // A query_metadata property that is not a plain name with a string value.
   "query-metadata-invalid",
] as const;

/**
 * `publisher_extract_column_type_mismatch_total{declared}`: the Malloy types a
 * stored column is checked against, and `cast_failed` (a build's cast of a
 * column to its declared type failed); any other counted `other`.
 */
export const MISMATCH_DECLARED_TYPES = [
   "string",
   "number",
   "boolean",
   "date",
   "timestamp",
   "timestamptz",
   "cast_failed",
] as const;
export type MaterializationMode = (typeof MATERIALIZATION_MODES)[number];

/**
 * What a build makes: `materialize` a `#(materialize)` table, `persist` a
 * `#@ persist` table, `rollup` a `#(rollup)` rollup, `view` a persisted view, `pair` a pair table (an inlined join_many),
 * `extract` an extract's generation (tier `extract`), which is no stored
 * table's kind.
 */
export const BUILD_KINDS = [
   "materialize",
   "persist",
   "rollup",
   "view",
   "query",
   "pair",
   "extract",
] as const satisfies readonly (TableKind | "extract")[];
export type BuildKind = (typeof BUILD_KINDS)[number];

/** Where a table is built: the source's own warehouse, or an extract's catalog. */
export const BUILD_TIERS = TIERS;
export type BuildTier = (typeof BUILD_TIERS)[number];

/** A full rebuild, or an incremental delta applied in place. */
export const BUILD_METHODS = ["full", "delta"] as const;
export type BuildMethod = (typeof BUILD_METHODS)[number];

/**
 * One source's outcome in a run: `built` (a skipped incremental refresh
 * included, since its table stands current), `reused` (carried forward
 * unchanged, or supplied by reference), `refused` (the eligibility gate),
 * `failed`, or `cancelled` (failed because the run was cancelled).
 */
export const BUILD_OUTCOMES = [
   "built",
   "reused",
   "refused",
   "failed",
   "cancelled",
] as const;
type BuildOutcome = (typeof BUILD_OUTCOMES)[number];

/**
 * Why a build failed, for whoever decides on a retry: `deterministic`,
 * `transient` and `unclassified` are `BuildRetryable` false, true and
 * undefined (build_failure_class.ts); `billed_read_lost` is an extract build
 * whose warehouse read ran and was charged and whose rows were not captured,
 * so a retry pays for it again. `none` is every outcome but `failed`.
 */
export const FAILURE_CLASSES = [
   "none",
   "deterministic",
   "transient",
   "unclassified",
   "billed_read_lost",
] as const;
export type FailureClass = (typeof FAILURE_CLASSES)[number];

/**
 * Why an incremental refresh seeded or skipped (the step counter's `reason`):
 * one vocabulary for both mechanisms, a stored table's and an extract's
 * ({@link INCREMENTAL_STEP_MECHANISMS}). A value one mechanism never reaches
 * is simply never counted under it.
 */
export const INCREMENTAL_STEP_REASONS = [
   // Seeds.
   "forced",
   "no_boundary",
   "lineage_changed",
   // A boundary recorded under a stored address from before the text
   // address (publisher-stored/1): every incremental reseeds once at
   // 0.28.0. The same values as before, by R4: a host must not read it as a
   // change of data (re-embedding an index over it, say).
   "address_scheme_changed",
   "table_renamed",
   "merge_unsupported",
   "table_unreadable",
   "table_emptied",
   "shape_mismatch",
   "ledger_entry_malformed",
   // The table's build stamp names a newer build than the one its recorded
   // boundary describes: a reseed or a delta landed whose manifest the
   // ledger never received.
   "table_rebuilt_since_ledger",
   // An upstream column's type is not the one the table's last full build
   // read, or nothing records what that build read (a table built before
   // 0.30.0 whose entry could not say).
   "upstream_types_changed",
   "upstream_types_unrecorded",
   // The delta could not be planned.
   "plan_error",
   // A merge's delta held one `merge_key=` value twice, so it was rolled back.
   "merge_key_not_unique",
   // An incremental extension that could not prove it last read its
   // incremental parent's immediately prior table, so it rebuilds.
   "upstream_generation_skipped",
   // An incremental extension on another watermark than its incremental
   // parent's, rebuilt whenever the parent's table changed.
   "upstream_watermark_differs",
   // An extract's base generation is no longer its table's head (a newer
   // snapshot, a rollback), so a delta has nothing it may extend.
   "head_mismatch",
   // An extract's base generation's snapshot, or its table, is gone.
   "base_snapshot_missing",
   // Skips.
   "frontier_unreadable",
   "not_advanced",
] as const;
export type IncrementalStepReason = (typeof INCREMENTAL_STEP_REASONS)[number];

/**
 * Which mechanism an incremental step refreshed (the step counter's
 * `mechanism`): a stored table (`#(materialize)`, `#@ persist`) or an
 * extract (`#(extract)`).
 */
export const INCREMENTAL_STEP_MECHANISMS = ["stored", "extract"] as const;
export type IncrementalStepMechanism =
   (typeof INCREMENTAL_STEP_MECHANISMS)[number];

/** Bucket boundaries of the build-duration histogram, in milliseconds. */
export const BUILD_DURATION_BUCKETS_MS = [
   100, 500, 1_000, 5_000, 15_000, 60_000, 300_000, 900_000, 3_600_000,
];
/** Bucket boundaries of the build-read histogram, in bytes: 1 MB to 10 TB by decades. */
const BUILD_READ_BYTES_BUCKETS = [1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13];
/**
 * `partial` is a run that committed a manifest while some of its sources failed:
 * distinct from `success` because the manifest is missing tables a consumer
 * expected, and from `failed` because the sources that did build are usable.
 */
export const MATERIALIZATION_OUTCOMES = [
   "success",
   "partial",
   "failed",
   "cancelled",
   "swept",
] as const;
export type MaterializationOutcome = (typeof MATERIALIZATION_OUTCOMES)[number];
/**
 * Manifest bind outcome: timeout is split out from generic failure on
 * purpose, and `unchanged` is a rebind of the manifest already bound that
 * read and committed nothing.
 */
type ManifestBindOutcome = "bound" | "failed" | "timeout" | "unchanged";

/**
 * `publisher_query_route_total{leg}`: the router's legs, named as the router
 * names them (`served` is the served copy), `live`, and `extract`, a query
 * whose run read an extract's generation (never live).
 */
export const ROUTE_LEGS = [
   "view",
   "query",
   "rollup",
   "served",
   "live",
   "extract",
] as const;
type RouteLeg = (typeof ROUTE_LEGS)[number];
/**
 * `publisher_query_route_total{outcome}`: `denied` is a chosen leg whose
 * answer governance (`govern()`) refused, so the query was refused.
 */
export const ROUTE_OUTCOMES = [
   "used",
   "skipped",
   "fallback",
   "denied",
] as const;
type RouteOutcome = (typeof ROUTE_OUTCOMES)[number];
type SkipReason = components["schemas"]["SkipReason"];
/**
 * `publisher_query_route_total{reason}`: `NONE` when used, else the public
 * `SkipReason` the path report shows (one vocabulary for both).
 */
export const ROUTE_REASONS = [
   "NONE",
   "NOT_BUILT",
   "NOT_SERVED",
   "OPTED_OUT",
   "MISSING_FIELD",
   "SHAPE_MISMATCH",
   "ROW_LEVEL_GATE",
   "GRAIN_TOO_COARSE",
   "TIME_ZONE",
   "COUNT_SEMANTICS",
   "COMPARISON_SEMANTICS",
   "STALE",
   "READ_FAILED",
   "ACCESS_UNPROVEN",
] as const satisfies readonly ("NONE" | SkipReason)[];
export type RouteReason = (typeof ROUTE_REASONS)[number];
// Every public SkipReason is a route reason (the array above lists no other).
const ROUTE_REASONS_COVER_SKIP_REASONS: SkipReason extends RouteReason
   ? true
   : never = true;
void ROUTE_REASONS_COVER_SKIP_REASONS;

/** `publisher_served_copy_bind_total{scope}`. */
export const BIND_SCOPES = ["manifest", "source"] as const;
/** `publisher_served_copy_bind_total{outcome}`, by scope. */
export const BIND_OUTCOMES = [
   "bound",
   "declined",
   "failed",
   "timeout",
   "unchanged",
] as const;
/**
 * `publisher_served_copy_outcome_total{outcome}`: a source the served copy
 * serves with part of its copy read as written or left out (`partial`), or
 * does not serve (`declined`).
 */
export const SERVED_COPY_OUTCOMES = ["partial", "declined"] as const;
/**
 * Why a table was dropped (`publisher_materialization_drop_tables_total`):
 * `reclaim`, Publisher dropped a table on its own (a failed run's tables, a
 * table a readable name replaced, an archived or deleted version's tables,
 * a superseded extract generation);
 * `caller`, a caller dropped a package's materialized table
 * (`drop-materialized-table`, or `drop-storage-materialized-table` for an
 * extract's generation), after Publisher's checks passed.
 */
export const DROP_OCCASIONS = ["reclaim", "caller"] as const;
export type DropOccasion = (typeof DROP_OCCASIONS)[number];

/**
 * What a key check reads (`publisher_materialization_key_check_total{kind}`):
 * `inline_join`, an inlined join_one's key, which fails the build when it
 * repeats; `rollup`, a rollup's join_one key over its base's rows; `parent`, a
 * query source's primary key beside a rollup; `grain_join`, the key of a
 * join_one a rollup's grain reads, over the joined source's rows;
 * `pair_leaf`, a pair table's leaf key.
 */
export const KEY_CHECK_KINDS = [
   "inline_join",
   "rollup",
   "parent",
   "grain_join",
   "pair_leaf",
] as const;
export type KeyCheckKind = (typeof KEY_CHECK_KINDS)[number];

/**
 * What a key check found: `unique`; `not_unique` (a value repeats, or is NULL
 * where the check forbids it); `not_run` (it threw or could not run, so the
 * key reads as unknown); `reused` (an inline join check skipped because a
 * pass the run holds still describes the joined table).
 */
export const KEY_CHECK_OUTCOMES = [
   "unique",
   "not_unique",
   "not_run",
   "reused",
] as const;
type KeyCheckOutcome = (typeof KEY_CHECK_OUTCOMES)[number];

/**
 * Why a valid declaration is not built: its build plan refusal's reason
 * (`RefusedSource.reason`).
 */
export type EligibilityRefusalReason =
   components["schemas"]["RefusedSource"]["reason"];
const runCounter = lazyCounter(
   "publisher_materialization_runs_total",
   "Materialization runs finished. Labels: mode ('auto'|'orchestrated'), outcome ('success'|'partial'|'failed'|'cancelled'|'swept': settled FAILED by the lease or restart sweep).",
);
const runDuration = lazyHistogram(
   "publisher_materialization_run_duration_ms",
   "Wall-clock duration of a materialization run. Labels: mode ('auto'|'orchestrated'), outcome ('success'|'partial'|'failed'|'cancelled'|'swept': settled FAILED by the lease or restart sweep).",
);
const buildCounter = lazyCounter(
   "publisher_materialization_build_total",
   "Source builds, one per source per run at its finish or failure. Labels: " +
      "kind ('materialize'|'persist'|'rollup'|'view'|'query'|'pair'|'extract'), " +
      "tier ('database'; 'extract' for an extract's generation), outcome ('built'|'reused'|'refused'|'failed'|" +
      "'cancelled'), failure_class ('none' unless outcome is 'failed'; then " +
      "'deterministic'|'transient'|'unclassified'|'billed_read_lost'). " +
      "'billed_read_lost' is the expensive one: the warehouse read ran and was " +
      "charged and its rows were not captured, so a retry pays for it again.",
);
const buildDuration = lazyHistogram(
   "publisher_materialization_build_duration_ms",
   "Wall-clock duration of one source's build, for builds that ran (built or " +
      "failed; a skipped incremental refresh did no work and is not timed). " +
      "Labels: kind, tier, method ('full'|'delta').",
   { buckets: BUILD_DURATION_BUCKETS_MS },
);
const buildReadBytes = lazyHistogram(
   "publisher_materialization_build_read_bytes",
   "Warehouse bytes scanned by one source's build read, when the warehouse " +
      "reported a count; absent otherwise, never zero. Label: tier.",
   { unit: "By", buckets: BUILD_READ_BYTES_BUCKETS },
);
const annotationFindingsCounter = lazyCounter(
   "publisher_annotation_findings_total",
   "Coded findings on authored annotations (the #@ route, and the near-miss and malformed-route scan over every route), counted once each time a package is loaded and accepted for serving (boot, add, publish, reload; a refused publish and a gate re-run count nothing). A finding with more than one code is counted once under each. Labels: code (ANNOTATION_FINDING_CODES, e.g. 'persist-unknown-key', 'persist-unparseable', 'persist-not-built'; any other code 'other'), severity ('error', which fails the load, or 'warn').",
);
const incrementalStepCounter = lazyCounter(
   "publisher_materialization_incremental_step_total",
   'Refreshes of a stored table or extract declared refresh="incremental". ' +
      "Labels: mechanism ('stored'|'extract'), step ('delta'|'seed'|'skip'), " +
      "reason ('none' on a delta; for seed/skip a bounded reason code, " +
      "IncrementalStepReason, one vocabulary for both mechanisms). A 'seed' " +
      "is a full rebuild the delta path declined, so a rising seed rate means " +
      "the feature is not engaging — and the reason label says why without a " +
      "log dive.",
);
const buildPlanComputeDuration = lazyHistogram(
   "publisher_materialization_build_plan_compute_duration_ms",
   "Wall-clock duration of compiling a package's build plan at load " +
      "(Package.buildPlan). Label: computed_in ('worker': the package-load " +
      "worker, from the compile it already ran; 'main_thread': compiled " +
      "again on the event loop, when the worker left it).",
);
const buildPlanComputeFailedCounter = lazyCounter(
   "publisher_materialization_build_plan_compute_failed_total",
   "Package loads whose build plan failed to compute. The ROOT-CAUSE signal for " +
      "served_copy_bind{reason='build_plan_unavailable'}, which fires only " +
      "per declined entry per load -- a package that loads once and is never " +
      "reloaded ticks that counter once and then sits with its database tier " +
      "off and a flat total, indistinguishable from healthy.",
);
const autoLoadCounter = lazyCounter(
   "publisher_materialization_auto_load_total",
   "Auto-run manifest auto-load attempts. Label: outcome ('success'|'failed').",
);
const connectionDigestSkipCounter = lazyCounter(
   "publisher_materialization_connection_digest_skipped_total",
   "Connection digests skipped during build-plan compile because the connection did not resolve.",
);
const servedCopyBindCounter = lazyCounter(
   "publisher_served_copy_bind_total",
   "Serving's binds, once per stored table per bind. Labels: scope " +
      "('manifest': one manifest bind, from REST, auto-load or a rebind; " +
      "'source': one stored table deciding whether it serves), outcome " +
      "('bound'|'failed'|'timeout'|'unchanged' for a manifest; 'bound'|'declined' " +
      "for a source), reason ('none' when bound, else why: " +
      "'build_plan_unavailable' when the package's build plan failed to " +
      "compute, so every database source reverts to live; 'refused'; " +
      "'missing_table'; 'unquotable_name'; 'connection_mismatch' when the " +
      "table was built on another connection than its sources read; " +
      "'address_moved' when its entry's builtAddress is not its key). The " +
      "served copy's own outcomes " +
      "are publisher_served_copy_outcome_total.",
);
const servedCopyOutcomeCounter = lazyCounter(
   "publisher_served_copy_outcome_total",
   "Sources a model's served copy does not serve whole, once per source per " +
      "model per snapshot it compiles, so a source two models read is " +
      "counted by each. Labels: outcome ('partial': it serves with an " +
      "inlined join read as written; 'declined': it does not serve, which " +
      "beats 'partial'), reason (the served copy's reason, as its package " +
      "warning, 'inline_join_kept' being the partial one). An extension table that falls back to its own blocks " +
      "('compile_failed', 'reroot_not_compiled') may still serve, and is " +
      "counted 'declined'.",
);
const manifestBindDegradedCounter = lazyCounter(
   "publisher_materialization_manifest_bind_degraded_total",
   "Manifest entries bound with an UNQUOTED table path because their connection " +
      "could not be resolved (serve-side bind) or is absent from the build " +
      "(build-side seed). A misconfiguration that breaks the source on a " +
      "case-folding engine (Snowflake); alertable.",
);
const sharedAddressInstructionCounter = lazyCounter(
   "publisher_materialization_shared_address_instructions_total",
   "Content addresses that arrived with more than one instruction naming a " +
      "DIFFERENT physical table. The host minted a table per source where " +
      "several sources share one artifact. With a sourceID on each instruction " +
      "every table is built and only one is recorded, so the rest are orphaned; " +
      "without one the last instruction wins and the earlier names are never " +
      "built. Wasteful, not wrong — the table's CONTENT is the same either way.",
);
const tableCollisionCounter = lazyCounter(
   "publisher_materialization_table_collision_total",
   "Two definitions with DIFFERENT content addresses materializing into ONE " +
      "physical table. Each build overwrites the other's rows while both " +
      "addresses resolve to the table at serve time, so a query is answered " +
      "from another source's data. A wrong answer, not wasted work — page on " +
      "this one. Counted, then refused before any write.",
);
const notRerootedCounter = lazyCounter(
   "publisher_materialization_not_rerooted_total",
   "Bound materialized sources a model's served copy holds and does not " +
      "re-root on their table, with no served-copy-not-served reason to say " +
      "why (serve verdict reason `not_rerooted`). A Publisher defect, not an " +
      "author mistake: queries on the source are answered live. Once per " +
      "source per compile of a served copy that leaves it. Label: tier " +
      "('database').",
);
const dropTablesCounter = lazyCounter(
   "publisher_materialization_drop_tables_total",
   "Physical tables dropped. Labels: outcome ('success'|'failed'), tier " +
      "('database'; 'extract' for a table in a storage destination: an " +
      "extract's generation, or a table an older release recorded there), " +
      "occasion ('reclaim' when Publisher dropped it on its own: " +
      "a table a readable name replaced, an archived " +
      "or deleted version's tables, a superseded extract generation; 'caller' when a caller dropped a " +
      "package's materialized table through " +
      "DELETE .../materializedTables/{tableName}).",
);
const scheduledFireCounter = lazyCounter(
   "publisher_materialization_scheduled_fires_total",
   "Standalone-scheduler attempts to fire a package's materialization.schedule. " +
      "Label: outcome ('fired': a run started; 'retried': a run started " +
      "that retries the occurrence's failed run; 'held': the occurrence " +
      "waits, once per hold, for the run in its slot or for the scheduler's " +
      "runs in flight to drop under materialization.schedulerMaxRuns; " +
      "'conflict': refused because a host owns the package, or a table " +
      "another run writes; 'error': the create failed).",
);
const schedulerFireSkippedCounter = lazyCounter(
   "publisher_materialization_scheduler_fires_skipped_total",
   "Standalone-scheduler fires skipped because the schedule came due again " +
      "while its previous fire's create was still running (a version " +
      "compiles first), not its run: a run that holds the slot is counted " +
      "'held' on publisher_materialization_scheduled_fires_total. A run of " +
      "skips for one schedule means its fire is stuck; other schedules are " +
      "not affected.",
);
const queryRouteCounter = lazyCounter(
   "publisher_query_route_total",
   "The router's decision on each leg it considered for a query, counted once " +
      "the query is answered. Labels: leg ('view'|'query'|'rollup'|'served'|'live'|'extract'; " +
      "'query' is a persisted named query, 'extract' a query whose run read " +
      "an extract, counted 'used' in place of 'live'), " +
      "outcome ('used'|'skipped'|'fallback': a chosen leg whose run failed and " +
      "was answered live|'denied': a chosen leg whose answer governance " +
      "refused, so the query was refused), reason ('NONE' when used or " +
      "denied, else the path report's SkipReason; 'READ_FAILED' with " +
      "'fallback'). A leg that does not apply to " +
      "the query is not counted; 'live' is counted 'used' when it answered a " +
      "query the router counted a leg for.",
);
const answerUnprovenCounter = lazyCounter(
   "publisher_query_answer_unproven_total",
   "Stored answers governance could not prove an inherited filter on, whose " +
      "query another stored table or live then answered, one for each query " +
      "and leg. " +
      "Not expected: the package carries a materialization-answer-unproven " +
      "warning for each. Label: leg ('view'|'query'|'rollup'|'served').",
);
const queryRouteDuration = lazyHistogram(
   "publisher_query_route_duration_ms",
   "Wall-clock time the router spent choosing how to answer a query, for a " +
      "query with at least one serving leg that applied: the row-level veto " +
      "and each leg's compile, up to the leg chosen. Not the query's run. " +
      "Label: leg ('view'|'query'|'rollup'|'served'|'live'), the one that " +
      "answered.",
);
const keyCheckCounter = lazyCounter(
   "publisher_materialization_key_check_total",
   "Key checks a run made over the rows it read or wrote. Labels: kind " +
      "('inline_join'|'rollup'|'parent'|'grain_join'|'pair_leaf'), outcome " +
      "('unique'|'not_unique'|'not_run'|'reused'). An inline_join that is " +
      "not_unique fails its build; every other not_unique or not_run leaves " +
      "the key unknown or repeated, so queries that need it unique are " +
      "answered live.",
);
const contractCaptureCounter = lazyCounter(
   "publisher_materialization_contract_capture_total",
   "Column contracts a build captured over the table it wrote. Labels: tier " +
      "('database'), outcome ('captured'|'unread'). An unread " +
      "capture records no contract: the table is not served from until it " +
      "is rebuilt (serve verdict reason contract_missing).",
);
const incompatibleDetectedCounter = lazyCounter(
   "publisher_materialization_incompatible_detected_total",
   "Bound tables a bind's catalog read, or a standalone run's read of the " +
      "tables it would carry, found no longer matching the column contract " +
      "their build recorded, so they answer live until rebuilt (a run " +
      "rebuilds them rather than carry them). " +
      "Labels: trigger ('bind'|'run'), code ('column_gone'|'column_retyped'|" +
      "'collation_changed'|'declared_moved'|'other'). A failed stored read is " +
      "never counted: it leaves the table unread until that read.",
);
/**
 * Where a query walks the IR for a fact a compile or bind records, because
 * the record does not cover it (an inline `extend`, an unrecorded lane or
 * stored set).
 */
export type QueryWalkSite =
   | "served_copy_declines"
   | "scope"
   | "rollup_candidates"
   | "path_chain";
const queryWalkCounter = lazyCounter(
   "publisher_query_walks_total",
   "IR walks a query made for a fact the served copy's compile or the bind " +
      "records, because the record did not cover the query (an inline " +
      "extend, an unrecorded lane or stored set). Labels: site " +
      "('served_copy_declines'|'scope'|'rollup_candidates'|'path_chain'). " +
      "Temporary: once a site stays at zero across a deployment, its walk " +
      "is deleted, and this counter with the last of them.",
);
const attributionSkippedCounter = lazyCounter(
   "publisher_extract_build_attribution_skipped_total",
   "Extract builds whose warehouse read went out UNATTRIBUTED while tagging was " +
      "on. Label: reason ('job_listing_unavailable'|'tag_failed'|" +
      "'read_row_not_found'|'read_row_ambiguous'|'cost_query_failed'). " +
      "The read still ran and the " +
      "build still succeeded — what was lost is the label in the customer's own " +
      "query history, and the cost on this side. Without this an operator who " +
      "turns tagging on and sees nothing has a single log line to go on.",
);
const eligibilityRefusedCounter = lazyCounter(
   "publisher_materialization_eligibility_refused_total",
   "Valid materialization declarations that are not built (`#@ persist`, " +
      "`#(materialize)`, a persisted view or query, a rollup), once per " +
      "declaration per plan derivation, and the refusals only a run finds. " +
      "Label: reason, the build plan refusal's `RefusedSource.reason` " +
      "(api-doc.yaml lists the values and which are retained and no " +
      "longer produced).",
);
const storedColumnTypeMismatchCounter = lazyCounter(
   "publisher_extract_column_type_mismatch_total",
   "Stored columns whose DuckDB type does not serve as the type Malloy " +
      "declares for them. Labels: stage ('build' = " +
      "found after an extract build; 'serve' = found when a model's bindings " +
      "are set, then cast on read or left out of the served copy so queries " +
      "reading it are answered live), declared (the Malloy type: 'string'|" +
      "'number'|'boolean'|'date'|'timestamp'|'timestamptz', 'cast_failed' " +
      "when a build's cast failed, else 'other').",
);
const uncheckedUpstreamReadCounter = lazyCounter(
   "publisher_materialization_upstream_read_unchecked_total",
   "Stored upstream tables a build read unchecked, one per upstream per " +
      "build: a host's " +
      "reference carried no nativeSchema, so the " +
      "table's columns could not be checked against its build. Label: build " +
      "('chained' for a build over the upstream, 'rollup' for a database " +
      "rollup over its stored base).",
);

/**
 * Record a standalone-scheduler fire attempt. `fired` = a SCHEDULER run
 * started; `retried` = one started that retries the occurrence's failed run;
 * `held` = the occurrence waits behind a run in its slot, or the cap on runs
 * in flight (once per hold); `conflict` = refused by a conflict that names
 * no run (a host owns it, a table another run writes); `error` = the create
 * failed.
 */
export function recordScheduledFire(
   outcome: "fired" | "retried" | "held" | "conflict" | "error",
): void {
   scheduledFireCounter().add(1, { outcome });
}

/**
 * Why a query an extract would answer was refused at serve time: its
 * extract's state (`awaiting_build`, `refused`, `expired`, the 409s: an
 * extract past its bound answers `SOURCE_REFUSED`), what
 * the query asked of the copy (`refinement`, `timezone`, the 400s), or a
 * destination catalog that could not be read (`catalog_unreadable`, a 503).
 */
export const EXTRACT_REFUSAL_REASONS = [
   "awaiting_build",
   "expired",
   "refused",
   "refinement",
   "timezone",
   "catalog_unreadable",
] as const;
export type ExtractRefusalReason = (typeof EXTRACT_REFUSAL_REASONS)[number];

const extractRefusalsCounter = lazyCounter(
   "publisher_extract_refusals_total",
   "Queries an extract would answer, refused at serve time. Label: reason " +
      "('awaiting_build'|'expired'|'refused': the extract's state, a 409; " +
      "'refinement'|'timezone': what the query asked of the copy, " +
      "a 400; 'catalog_unreadable': the destination's catalog could not " +
      "be read, a 503).",
);

/** Record a query an extract would answer, refused at serve time. */
export function recordExtractRefusal(reason: ExtractRefusalReason): void {
   extractRefusalsCounter().add(1, { reason });
}

/** Record a due standalone-scheduler fire skipped while its previous fire ran. */
export function recordSchedulerFireSkipped(): void {
   schedulerFireSkippedCounter().add(1);
}

/**
 * The states `publisher_materialization_schedules` counts schedules in, as
 * a package's `materializationSchedule.state` reports each: `armed`, `due`,
 * `held` (behind a run in its slot, or the cap on runs in flight), `stuck`
 * (held through two of its cron's instants by one run that has not
 * settled), `disarmed` (declared, and not fired by this server); and
 * `failing`, beside them, its last three fires or more failed in a row.
 * Fixed, so the gauge's cardinality is bounded.
 */
export const SCHEDULE_STATES = [
   "armed",
   "due",
   "held",
   "stuck",
   "disarmed",
   "failing",
] as const;
export type ScheduleStateLabel = (typeof SCHEDULE_STATES)[number];

let observedSchedules: (() => Record<ScheduleStateLabel, number>) | null = null;

const schedulesGauge = lazyInstrument(() => {
   const gauge = publisherMeter().createObservableGauge(
      "publisher_materialization_schedules",
      {
         description:
            "Standalone-scheduler schedules in each state, every state reported, 0 when none is in it; the states a package's materializationSchedule.state reports, and failing beside them. Label: state ('armed'; 'due'; 'held': waiting for the run in its slot, or for the cap on runs in flight; 'stuck': held through two of its cron's instants by one run that has not settled; the run is not stopped; 'disarmed': declared and not fired by this server; 'failing': its last 3 fires or more failed in a row; it keeps firing on its cron).",
      },
   );
   gauge.addCallback((result) => {
      if (!observedSchedules) return;
      let counts: Record<ScheduleStateLabel, number>;
      try {
         counts = observedSchedules();
      } catch {
         // A scrape must not fail on this gauge; it reports nothing this time.
         return;
      }
      for (const state of SCHEDULE_STATES) {
         result.observe(counts[state] ?? 0, { state });
      }
   });
   return gauge;
});

/** `publisher_materialization_schedules`, read from `count` at each scrape. */
export function observeSchedules(
   count: () => Record<ScheduleStateLabel, number>,
): void {
   observedSchedules = count;
   schedulesGauge();
}

/** Record the outcome and duration of a materialization build. */
export function recordMaterializationRun(
   mode: MaterializationMode,
   outcome: MaterializationOutcome,
   durationMs: number,
): void {
   runCounter().add(1, { mode, outcome });
   runDuration().record(durationMs, { mode, outcome });
}

/**
 * One source's build outcome in a run. `failureClass` is required with
 * `failed` and absent otherwise, so the counter's `failure_class` is `none`
 * exactly when the outcome is not `failed`.
 */
type BuildOutcomeLabels =
   | {
        kind: BuildKind;
        tier: BuildTier;
        outcome: "failed";
        failureClass: Exclude<FailureClass, "none">;
     }
   | {
        kind: BuildKind;
        tier: BuildTier;
        outcome: Exclude<BuildOutcome, "failed">;
        failureClass?: never;
     };

/**
 * Count one source's build outcome. Called once per source per run, at the
 * build loop (instructed_build.ts) for a source the run tried, and at the
 * commit for one it reused; never from inside a tier's strategies, whose
 * retries and fallbacks would count one source twice.
 *
 * `refused` with an orchestrated run should stay rare: a host that builds
 * from the build plan never instructs a source the plan refused, so a count
 * there means the plan and the build's own gate disagreed about a source.
 */
export function recordBuildOutcome(labels: BuildOutcomeLabels): void {
   buildCounter().add(1, {
      kind: labels.kind,
      tier: labels.tier,
      outcome: labels.outcome,
      failure_class: labels.outcome === "failed" ? labels.failureClass : "none",
   });
}

/**
 * Record how long one source's build ran. Labelled by kind, tier and method:
 * a delta and a CTAS, or a passthrough into a destination and an in-warehouse
 * build, have latency profiles too different to pool.
 */
export function recordBuildDuration(
   durationMs: number,
   labels: { kind: BuildKind; tier: BuildTier; method: BuildMethod },
): void {
   buildDuration().record(durationMs, {
      kind: labels.kind,
      tier: labels.tier,
      method: labels.method,
   });
}

/**
 * Record the warehouse bytes one build read, when the warehouse reported a
 * count. Nothing is recorded for a missing or zero count: null is not zero,
 * and a zero would average into the series as a free read.
 */
export function recordBuildReadBytes(
   bytes: number | null | undefined,
   tier: BuildTier,
): void {
   if (typeof bytes !== "number" || !(bytes > 0)) return;
   buildReadBytes().record(bytes, { tier });
}

/**
 * Count the coded annotation findings of one package accepted for serving,
 * one increment per finding and code: `code` is the warning's code, or each
 * of its `codes` when it has more than one, and `severity` its severity (`error` or `warn`). An `error` count can only come from a package
 * published before its refusal existed, since publish refuses an invalid
 * finding before the package is served.
 */
export function recordAnnotationFindings(
   warnings: ReadonlyArray<{
      code?: string;
      codes?: readonly string[];
      severity?: string;
   }>,
): void {
   for (const { code, codes, severity } of warnings) {
      if (!code) continue;
      for (const each of codes ?? [code]) {
         annotationFindingsCounter().add(1, {
            code: closedLabel(ANNOTATION_FINDING_CODES, each),
            severity: severity === "error" ? "error" : "warn",
         });
      }
   }
}

/**
 * Record what one incremental source's refresh actually did. The delta:seed
 * ratio is the health signal for the feature: a source that declares incremental
 * refresh but keeps seeding is being rebuilt in full every run, which is correct
 * but costs exactly what the declaration was meant to save. The `reason` label
 * (seed/skip only) is the bounded code for why; the free-text specifics stay in
 * the accompanying warn log. An extract's steps are counted beside a stored
 * table's, told apart by `mechanism`.
 */
export function recordIncrementalStep(
   step: "delta" | "seed" | "skip",
   reason?: IncrementalStepReason,
   mechanism: IncrementalStepMechanism = "stored",
): void {
   // `none` on a delta, as build_total's failure_class is `none` unless
   // failed: every series carries every label.
   incrementalStepCounter().add(1, {
      mechanism,
      step,
      reason: reason ?? "none",
   });
}

/**
 * Record the wall-clock cost of a package's build plan at load
 * (`Package.buildPlan`). `computed_in` separates the two populations: `worker`
 * is the package-load worker deriving it from the compile it already ran (see
 * WorkerBuildPlan.durationMs); `main_thread` is the derivation that compiles
 * the package again on the event loop, which a load takes only when the
 * worker left the plan at its soft deadline.
 */
export function recordBuildPlanComputeDuration(
   durationMs: number,
   computedIn: "worker" | "main_thread",
): void {
   buildPlanComputeDuration().record(durationMs, { computed_in: computedIn });
}

/**
 * Record that a package's build plan failed to compute at load. The package
 * name stays in the accompanying warn log rather than becoming a label, as
 * everywhere else in this file.
 */
export function recordBuildPlanComputeFailed(): void {
   buildPlanComputeFailedCounter().add(1);
}

/**
 * Record an auto-run manifest auto-load attempt. A failure does not fail the
 * run, whose tables were built: the run reaches MANIFEST_FILE_READY with
 * `autoLoad: "failed"` on its metadata and its `error` set, and queries are
 * not answered from the new tables until the package's next reload or restart.
 */
export function recordAutoLoadOutcome(outcome: "success" | "failed"): void {
   autoLoadCounter().add(1, { outcome });
}

/**
 * Record that a connection digest could not be computed during build-plan
 * compilation because the connection failed to resolve. The resulting sourceEntityIds
 * are computed without a digest, so this is a correctness signal, not just noise.
 */
export function recordConnectionDigestSkipped(): void {
   connectionDigestSkipCounter().add(1);
}

/**
 * Record a content address that arrived with instructions naming more than one
 * physical table. The publisher cannot resolve this — the host asked for both
 * tables — so it builds each and records one, leaving the others unreferenced.
 */
export function recordSharedAddressInstructions(): void {
   sharedAddressInstructionCounter().add(1);
}

/**
 * Record two definitions materializing into one physical table. Distinct from
 * {@link recordSharedAddressInstructions}: that one is a host minting more tables
 * than an artifact needs (wasteful), this one is two different relations sharing a
 * table (serve-time wrong data).
 */
export function recordTableCollision(): void {
   tableCollisionCounter().add(1);
}

/**
 * Record a manifest-bind attempt (publisher binding a configured manifest to a
 * package at load). `timeout` is distinguished from `failure` so operators can
 * tell an unreachable/slow manifest store from a malformed manifest.
 */
export function recordManifestBind(outcome: ManifestBindOutcome): void {
   servedCopyBindCounter().add(1, {
      scope: "manifest",
      outcome,
      reason: "none",
   });
}

/** Record one source entry a bind admitted to serve. */
export function recordSourceBound(): void {
   servedCopyBindCounter().add(1, {
      scope: "source",
      outcome: "bound",
      reason: "none",
   });
}

/**
 * Record one source entry the bind declined: the plan, its refusal, a table
 * built from another definition. `build_plan_unavailable` is the one to
 * alert on: every database source of the package reverts to live until a
 * load succeeds.
 */
export function recordSourceDeclined(reason: BindDeclineReason): void {
   servedCopyBindCounter().add(1, {
      scope: "source",
      outcome: "declined",
      reason,
   });
}

/**
 * Record one source the served copy's compile did not serve whole, with the
 * outcome `servedCopyOutcomes` resolved for it: `partial` when it still
 * serves with part of its copy read as written or left out, else `declined`.
 */
export function recordServedCopyOutcome(
   outcome: (typeof SERVED_COPY_OUTCOMES)[number],
   reason: ServedCopyProblemReason,
): void {
   servedCopyOutcomeCounter().add(1, { outcome, reason });
}

/**
 * A single manifest entry bound with an unquoted table path because its
 * connection could not be resolved for quoting. Per-entry degradation (the rest
 * of the bind succeeds), distinct from the whole-bind {@link recordManifestBind}
 * outcome — hence its own counter rather than a label on that one.
 */
export function recordManifestBindDegraded(): void {
   manifestBindDegradedCounter().add(1);
}

/** Record a best-effort physical-table drop, and why it was dropped. */
export function recordDropTables(
   outcome: "success" | "failed",
   tier: BuildTier,
   occasion: DropOccasion,
): void {
   dropTablesCounter().add(1, { outcome, tier, occasion });
}

/** Record one key check a run made, and what it found. */
export function recordKeyCheck(
   kind: KeyCheckKind,
   outcome: KeyCheckOutcome,
): void {
   keyCheckCounter().add(1, { kind, outcome });
}

/**
 * Record a table a bind's catalog read found incompatible with its contract
 * (package_materialization.ts), by code. A failed stored read is never
 * counted: it leaves the table unread until that read.
 */
export function recordIncompatibleDetected(
   trigger: "bind" | "run",
   code: string,
): void {
   incompatibleDetectedCounter().add(1, {
      trigger,
      code: closedLabel(INCOMPATIBLE_CODES, code),
   });
}

/** Record one query-path walk for a recorded fact. */
export function recordQueryWalk(site: QueryWalkSite): void {
   queryWalkCounter().add(1, { site });
}

/** Record one column contract capture (run/column_contract_capture.ts). */
export function recordContractCapture(
   tier: BuildTier,
   outcome: "captured" | "unread",
): void {
   contractCaptureCounter().add(1, { tier, outcome });
}

/** Record a stored answer governance could not prove, whose query another answered. */
export function recordAnswerUnproven(leg: Leg): void {
   answerUnprovenCounter().add(1, { leg });
}

/** Record how long the router took to choose the leg that answered a query. */
export function recordQueryRouteDuration(
   durationMs: number,
   leg: RouteLeg,
): void {
   queryRouteDuration().record(durationMs, { leg });
}

/**
 * Record a build that ran its warehouse read WITHOUT attribution, despite tagging
 * being on. Not a failure — the build succeeded and the rows are correct — which
 * is exactly why it needs a counter: nothing else about the run looks wrong.
 */
export function recordAttributionSkipped(
   reason:
      | "job_listing_unavailable"
      | "tag_failed"
      | "read_row_not_found"
      | "read_row_ambiguous"
      | "cost_query_failed",
): void {
   attributionSkippedCounter().add(1, { reason });
}

/**
 * Record a materialization-eligibility refusal. A build plan's refusals are
 * counted as it is derived and recorded where the plan is adopted (a load, a
 * run's guard), each source in its `refusedSources` once, under the reason
 * there, and never a source it does not refuse (a database source only
 * unservable from storage); a run records the refusals only it can find. The
 * `given` reason is a security refusal (a frozen given-filtered table would
 * leak rows across tenants); worth tracking how often authors attempt it.
 */
export function recordEligibilityRefused(
   reason: EligibilityRefusalReason,
): void {
   eligibilityRefusedCounter().add(1, { reason });
}

/**
 * Record a stored column whose type does not serve as its declared Malloy type:
 * at `build`, found in the landed table's schema; at `serve`, found when a
 * model's bindings are set (the served copy casts it on read, or leaves it
 * out so queries reading it are answered live).
 */
export function recordStoredColumnTypeMismatch(
   stage: "build" | "serve",
   declared: string,
): void {
   storedColumnTypeMismatchCounter().add(1, {
      stage,
      declared: closedLabel(MISMATCH_DECLARED_TYPES, declared),
   });
}

/**
 * One leg of a routed query: what the router did with it, and why
 * (`publisher_query_route_total`).
 */
export function recordQueryRoute(
   leg: RouteLeg,
   outcome: RouteOutcome,
   reason: RouteReason,
): void {
   queryRouteCounter().add(1, { leg, outcome, reason });
}

/**
 * Record a build that read a host-referenced upstream table unchecked (see
 * {@link uncheckedUpstreamReadCounter}). Once per build per upstream.
 */
export function recordUpstreamReadUnchecked(build: "chained" | "rollup"): void {
   uncheckedUpstreamReadCounter().add(1, { build });
}

/**
 * Record a bound source the served copy left unserved for no named reason
 * (see {@link notRerootedCounter}). Once per source per compile of a copy
 * that leaves it.
 */
export function recordNotRerooted(tier: BuildTier): void {
   notRerootedCounter().add(1, { tier });
}

/**
 * What refreshed a package's serve bindings
 * (`publisher_materialization_rebind_total{trigger}`): `store`, the
 * package's loaded copies rebound from the run store (after a run commits, a
 * table is dropped or a run deleted); `lapse`, a
 * bound table's freshness window lapsing; `capability`, a string capability
 * read that re-derived the plan; `catalog`, the bound tables read again after
 * a stored read failed; `retry`, a retry of the tables a bind left unread.
 */
export const REBIND_TRIGGERS = [
   "store",
   "lapse",
   "capability",
   "catalog",
   "retry",
] as const;
export type RebindTrigger = (typeof REBIND_TRIGGERS)[number];

/**
 * Who read a bound table's columns
 * (`publisher_materialization_table_read_total{trigger}`): a `bind` (and
 * the rebind from the catalog), a standalone `run` holding the tables it
 * would carry, or a `retry` of the tables a bind left unread.
 */
export const TABLE_READ_TRIGGERS = ["bind", "run", "retry"] as const;
export type TableReadTrigger = (typeof TABLE_READ_TRIGGERS)[number];
/** What a table read found: its columns, nothing (`unread`), or no answer in time. */
export const TABLE_READ_OUTCOMES = ["read", "unread", "timed_out"] as const;

/**
 * A retry of the bound tables a bind left unread
 * (`publisher_materialization_read_retry_total{outcome}`): `scheduled` each
 * time one is armed, `recovered` when a retry leaves nothing unread,
 * `exhausted` when the last try still left some.
 */
export const READ_RETRY_OUTCOMES = [
   "scheduled",
   "recovered",
   "exhausted",
] as const;

/** Where a served copy or variant compiled: a load worker, or this thread. */
export const COMPILE_PLACES = ["worker", "inline"] as const;
export type CompilePlace = (typeof COMPILE_PLACES)[number];

/**
 * Why a query's pin left a built table out
 * (`publisher_materialization_pin_excluded_total{reason}`): `expired`, past
 * its freshness bound (docs/inputs.md, §5).
 */
export const PIN_EXCLUSION_REASONS = ["expired"] as const;

/**
 * A simulation's warehouse read (`publisher_materialization_simulation_reads_total`):
 * `read`, it answered; `failed`, it threw; `timed_out`, it ran past its
 * time; `budget_spent`, it never started, the simulation's budget spent.
 */
export const SIMULATION_READ_OUTCOMES = [
   "read",
   "failed",
   "timed_out",
   "budget_spent",
] as const;
export type SimulationReadOutcome = (typeof SIMULATION_READ_OUTCOMES)[number];

const rebindCounter = lazyCounter(
   "publisher_materialization_rebind_total",
   "Refreshes of a package's serve bindings outside a load. Labels: trigger " +
      "('store'|'lapse'|'capability'|'catalog'|'retry'), outcome " +
      "('success'|'failed'). A failure leaves the bindings as they were: " +
      "the stored tables a refresh would have served answer live, or stale " +
      "ones keep serving, until the next bind.",
);
const tableReadCounter = lazyCounter(
   "publisher_materialization_table_read_total",
   "Bound tables whose columns a bind, a standalone run or a retry read, " +
      "one per table per read. Labels: trigger ('bind'|'run'|'retry'), tier " +
      "('database'), outcome ('read'|'unread'|'timed_out'). An " +
      "unread table answers live until a read of it succeeds; " +
      "incompatible_detected_total counts the tables that read and moved.",
);
const readRetryCounter = lazyCounter(
   "publisher_materialization_read_retry_total",
   "Retries of the bound tables a bind left unread, with backoff, up to ten " +
      "tries. Labels: tier ('database'), outcome ('scheduled'|" +
      "'recovered'|'exhausted'). 'exhausted' means the tables still unread " +
      "answer live until the next bind; a WARN log names the package.",
);
const planOmittedCounter = lazyCounter(
   "publisher_materialization_plan_omitted_total",
   "Sources (or files) an adopted build plan left out because planning them " +
      "failed, once per entry per adopted plan (a load, a re-derivation, a " +
      "run's own plan). Label: reason (BuildPlan.omittedSources[].reason: " +
      "'unkeyable'|'eligibility_check_failed'|'projection_failed'|" +
      "'rollup_companion_failed'|'rollup_companion_blanking_failed'|" +
      "'materialize_companion_failed'|'persisted_view_companion_failed'|" +
      "'model_refused'|" +
      "'address_shared_across_connections'|" +
      "'upstream_address_shared_across_connections', else 'other').",
);
const planFindingsCounter = lazyCounter(
   "publisher_materialization_plan_findings_total",
   "What a build plan's derivation found and could not say in the plan " +
      "(a degraded read, a source dropped with no other record, a companion " +
      "that did not compile), once per finding per derivation, beside the " +
      "log line that names the package. Label: code (PLAN_FINDING_CODES, " +
      "docs/configuration.md lists them).",
);
const serveVerdictsDuration = lazyHistogram(
   "publisher_materialization_serve_verdicts_duration_ms",
   "Wall-clock time to compute a package's serve verdicts (a package read, " +
      "a status poll, a preview). Label: outcome ('computed'|'failed').",
);
const servedCopyCompileDuration = lazyHistogram(
   "publisher_served_copy_compile_duration_ms",
   "Wall-clock time to compile one pass of a model's served copy, or one " +
      "variant of a persisted view, persisted query or rollup. Labels: leg " +
      "('served'|'view'|'query'|'rollup'), where ('worker': a package-load " +
      "worker, off the event loop; 'inline': this thread), outcome " +
      "('compiled'|'failed').",
   { buckets: [10, 50, 100, 250, 500, 1_000, 2_500, 5_000, 15_000, 60_000] },
);
const pinExcludedCounter = lazyCounter(
   "publisher_materialization_pin_excluded_total",
   "Built tables a query looked up and its pin left out, once per table per " +
      "query. Label: reason ('stale': past its freshness window, with no " +
      "fallback that serves it). The query is answered live.",
);
const simulationReadsCounter = lazyCounter(
   "publisher_materialization_simulation_reads_total",
   "Warehouse reads a simulated materialization made to predict its tables. " +
      "Label: outcome ('read'|'failed'|'timed_out'|'budget_spent': it never " +
      "started, the simulation's budget spent). A read that did not answer " +
      "leaves what it would have predicted unknown. Recorded once the " +
      "simulation's own unmetered scope has ended.",
);

/** Record one refresh of a package's serve bindings outside a load. */
export function recordRebind(
   trigger: RebindTrigger,
   outcome: "success" | "failed",
): void {
   rebindCounter().add(1, { trigger, outcome });
}

/** Record each table a read of bound tables answered, by what it found. */
export function recordTableReads(
   trigger: TableReadTrigger,
   tier: BuildTier,
   observed: Iterable<{ unread?: string } | object>,
): void {
   for (const o of observed) {
      const unread = (o as { unread?: string }).unread;
      tableReadCounter().add(1, {
         trigger,
         tier,
         outcome:
            unread === undefined
               ? "read"
               : unread === "timed_out"
                 ? "timed_out"
                 : "unread",
      });
   }
}

/** Record one step of a retry of the tables a bind left unread. */
export function recordReadRetry(
   tier: BuildTier,
   outcome: (typeof READ_RETRY_OUTCOMES)[number],
): void {
   readRetryCounter().add(1, { tier, outcome });
}

/** Record each source or file an adopted plan left out, by its reason. */
export function recordPlanOmissions(
   omissions: ReadonlyArray<{ reason: string }>,
): void {
   for (const { reason } of omissions) {
      planOmittedCounter().add(1, {
         reason: closedLabel<OmittedSourceReason>(
            OMITTED_SOURCE_REASONS,
            reason,
         ),
      });
   }
}

/** Record one finding of a build plan's derivation. */
export function recordPlanFinding(code: PlanFindingCode): void {
   planFindingsCounter().add(1, {
      code: closedLabel(PLAN_FINDING_CODES, code),
   });
}

/** Record how long a package's serve verdicts took to compute. */
export function recordServeVerdictsDuration(
   durationMs: number,
   outcome: "computed" | "failed",
): void {
   serveVerdictsDuration().record(durationMs, { outcome });
}

/** Record one served-copy pass's or variant's compile. */
export function recordServedCopyCompile(
   leg: Leg,
   where: CompilePlace,
   outcome: "compiled" | "failed",
   durationMs: number,
): void {
   servedCopyCompileDuration().record(durationMs, {
      leg: closedLabel(LEGS, leg),
      where,
      outcome,
   });
}

/** Record one built table a query's pin left out. */
export function recordPinExcluded(
   reason: (typeof PIN_EXCLUSION_REASONS)[number],
): void {
   pinExcludedCounter().add(1, { reason });
}

/** Record a simulation's warehouse reads, `count` of one outcome. */
export function recordSimulationReads(
   outcome: SimulationReadOutcome,
   count: number,
): void {
   if (count > 0) simulationReadsCounter().add(count, { outcome });
}

/** Visible for tests. Drops cached instruments so a fresh MeterProvider can capture emissions. */
export function resetMaterializationTelemetryForTesting(): void {
   assertTestSeam("resetMaterializationTelemetryForTesting");
   resetInstrumentsForTesting();
}
