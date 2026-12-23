// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { readdirSync, readFileSync } from "fs";
import * as path from "path";

import {
   BUILD_DURATION_BUCKETS_MS,
   BUILD_KINDS,
   BUILD_METHODS,
   BUILD_OUTCOMES,
   BUILD_TIERS,
   FAILURE_CLASSES,
   INCREMENTAL_STEP_REASONS,
   MATERIALIZATION_MODES,
   MATERIALIZATION_OUTCOMES,
   DROP_OCCASIONS,
   KEY_CHECK_KINDS,
   KEY_CHECK_OUTCOMES,
   observeSchedules,
   recordAnswerUnproven,
   recordQueryWalk,
   recordAnnotationFindings,
   recordAttributionSkipped,
   recordExtractRefusal,
   recordAutoLoadOutcome,
   recordBuildDuration,
   recordBuildOutcome,
   recordBuildPlanComputeDuration,
   recordBuildPlanComputeFailed,
   recordBuildReadBytes,
   INCREMENTAL_STEP_MECHANISMS,
   recordIncrementalStep,
   recordContractCapture,
   recordIncompatibleDetected,
   recordKeyCheck,
   recordManifestBindDegraded,
   recordQueryRoute,
   recordQueryRouteDuration,
   recordScheduledFire,
   recordSchedulerFireSkipped,
   recordSharedAddressInstructions,
   recordUpstreamReadUnchecked,
   recordStoredColumnTypeMismatch,
   recordTableCollision,
   recordNotRerooted,
   recordConnectionDigestSkipped,
   recordDropTables,
   recordEligibilityRefused,
   recordMaterializationRun,
   recordManifestBind,
   recordSourceBound,
   recordServedCopyOutcome,
   recordSourceDeclined,
   ANNOTATION_FINDING_CODES,
   closedLabel,
   COMPILE_PLACES,
   PIN_EXCLUSION_REASONS,
   READ_RETRY_OUTCOMES,
   REBIND_TRIGGERS,
   recordPinExcluded,
   recordPlanFinding,
   recordPlanOmissions,
   recordReadRetry,
   recordRebind,
   recordServedCopyCompile,
   recordServeVerdictsDuration,
   recordSimulationReads,
   recordTableReads,
   SIMULATION_READ_OUTCOMES,
   TABLE_READ_OUTCOMES,
   TABLE_READ_TRIGGERS,
   MISMATCH_DECLARED_TYPES,
   ROUTE_LEGS,
   ROUTE_OUTCOMES,
   ROUTE_REASONS,
   BIND_SCOPES,
   BIND_OUTCOMES,
   SERVED_COPY_OUTCOMES,
   resetMaterializationTelemetryForTesting,
} from "./materialization_metrics";
import { INCOMPATIBLE_CODES } from "./service/materialization/domain/column_contract";
import {
   INCREMENTAL_NO_MERGE_KEY_CODE,
   INCREMENTAL_SHARED_ADDRESS_CODE,
} from "./service/materialization/plan/incremental_policy";
import { GATE_FIELD_THROUGH_JOIN_NO_FRESHNESS_CODE } from "./service/materialization/plan/gate_join_freshness";
import {
   SOURCE_DECLINE_REASONS,
   servedCopyOutcomes,
   servesInPart,
} from "./service/materialization/domain/source_decline";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "./test_helpers/metrics_harness";
import {
   deprecatedRouteCodes,
   invalidCodes,
   ownedTagCodes,
   parseCodes,
} from "./service/core/annotations/annotation_placement";
import { GIVEN_CONTROL_UNKNOWN_KEY_CODE } from "./service/core/annotations/annotation_reader";
import { GIVEN_CONTROL_MISPLACED_CODE } from "./service/core/annotations/annotation_placement";
import { oneRoutePerLineCodes } from "./service/core/annotations/note_shape_findings";
import { withoutMetrics } from "./telemetry";

describe("materialization_metrics", () => {
   let harness: MetricsHarness;

   beforeEach(async () => {
      harness = await startMetricsHarness();
      // Drop cached instruments so they re-bind to this test's provider.
      resetMaterializationTelemetryForTesting();
   });

   afterEach(async () => {
      resetMaterializationTelemetryForTesting();
      await harness.shutdown();
   });

   it("counts runs labeled by mode and outcome", async () => {
      recordMaterializationRun("auto", "success", 10);
      recordMaterializationRun("auto", "success", 20);
      recordMaterializationRun("orchestrated", "failed", 5);

      expect(
         await harness.collectCounter("publisher_materialization_runs_total", {
            mode: "auto",
            outcome: "success",
         }),
      ).toBe(2);
      expect(
         await harness.collectCounter("publisher_materialization_runs_total", {
            mode: "orchestrated",
            outcome: "failed",
         }),
      ).toBe(1);
      // The duration carries the outcome too, so a failed run's time is
      // read apart from a successful one's.
      const failed = await harness.collectHistogram(
         "publisher_materialization_run_duration_ms",
         { mode: "orchestrated", outcome: "failed" },
      );
      expect(failed).toMatchObject({ count: 1, sum: 5 });
      const succeeded = await harness.collectHistogram(
         "publisher_materialization_run_duration_ms",
         { mode: "auto", outcome: "success" },
      );
      expect(succeeded).toMatchObject({ count: 2, sum: 30 });
   });

   it("counts one build per call, failure_class none unless failed", async () => {
      recordBuildOutcome({
         kind: "persist",
         tier: "database",
         outcome: "built",
      });
      recordBuildOutcome({
         kind: "persist",
         tier: "database",
         outcome: "reused",
      });
      recordBuildOutcome({
         kind: "rollup",
         tier: "database",
         outcome: "failed",
         failureClass: "billed_read_lost",
      });

      const points = await harness.collectAttributes(
         "publisher_materialization_build_total",
      );
      expect(points).toHaveLength(3);
      for (const point of points) {
         expect(Object.keys(point).sort()).toEqual([
            "failure_class",
            "kind",
            "outcome",
            "tier",
         ]);
         expect(point.failure_class === "none").toBe(
            point.outcome !== "failed",
         );
      }
      expect(
         await harness.collectCounter("publisher_materialization_build_total", {
            kind: "rollup",
            tier: "database",
            outcome: "failed",
            failure_class: "billed_read_lost",
         }),
      ).toBe(1);
      expect(
         await harness.collectCounter("publisher_materialization_build_total"),
      ).toBe(3);
   });

   it("times builds by kind, tier and method on the spec's buckets", async () => {
      recordBuildDuration(1234, {
         kind: "materialize",
         tier: "database",
         method: "delta",
      });
      const histogram = await harness.collectHistogram(
         "publisher_materialization_build_duration_ms",
         { kind: "materialize", tier: "database", method: "delta" },
      );
      expect(histogram).toMatchObject({ count: 1, sum: 1234 });
      expect(histogram.boundaries).toEqual(BUILD_DURATION_BUCKETS_MS);
      expect(BUILD_DURATION_BUCKETS_MS).toEqual([
         100, 500, 1000, 5000, 15000, 60000, 300000, 900000, 3600000,
      ]);
      expect(
         Object.keys(
            (
               await harness.collectAttributes(
                  "publisher_materialization_build_duration_ms",
               )
            )[0],
         ).sort(),
      ).toEqual(["kind", "method", "tier"]);
   });

   it("records bytes read only when the warehouse reported a positive count", async () => {
      recordBuildReadBytes(5e9, "database");
      recordBuildReadBytes(0, "database");
      recordBuildReadBytes(null, "database");
      recordBuildReadBytes(undefined, "database");

      const histogram = await harness.collectHistogram(
         "publisher_materialization_build_read_bytes",
      );
      expect(histogram).toMatchObject({ count: 1, sum: 5e9 });
      expect(histogram.boundaries).toEqual([
         1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13,
      ]);
      expect(
         await harness.collectAttributes(
            "publisher_materialization_build_read_bytes",
         ),
      ).toEqual([{ tier: "database" }]);
   });

   it("keeps every build label to the spec's vocabulary and series bound", () => {
      // Adding a value is a reviewed change: these lists are the contract
      // (materialization v2 plan, "Step 4 specification").
      expect([...BUILD_KINDS]).toEqual([
         "materialize",
         "persist",
         "rollup",
         "view",
         "query",
         "pair",
         "extract",
      ]);
      expect([...BUILD_TIERS]).toEqual(["database", "extract"]);
      expect([...BUILD_METHODS]).toEqual(["full", "delta"]);
      expect([...BUILD_OUTCOMES]).toEqual([
         "built",
         "reused",
         "refused",
         "failed",
         "cancelled",
      ]);
      expect([...FAILURE_CLASSES]).toEqual([
         "none",
         "deterministic",
         "transient",
         "unclassified",
         "billed_read_lost",
      ]);
      expect([...MATERIALIZATION_MODES]).toEqual(["auto", "orchestrated"]);
      expect([...MATERIALIZATION_OUTCOMES]).toEqual([
         "success",
         "partial",
         "failed",
         "cancelled",
         "swept",
      ]);
      // 16 (table_rebuilt_since_ledger the newest), plus head_mismatch and
      // base_snapshot_missing (an extract's), address_scheme_changed (the
      // flip's one reseed), and upstream_types_changed and
      // upstream_types_unrecorded (an upstream column retyped).
      expect(INCREMENTAL_STEP_REASONS).toHaveLength(21);

      // Each kind builds in one tier: a stored kind in `database`, an extract
      // in `extract`. build_total: failure_class is none for the four other
      // outcomes, and one of the four failure classes when failed:
      // 7 x (4 + 4) = 56.
      const failedClasses = FAILURE_CLASSES.length - 1;
      const notFailed = BUILD_OUTCOMES.length - 1;
      expect(BUILD_KINDS.length * (notFailed + failedClasses)).toBe(56);
      // build_duration_ms: 7 x 2 = 14; build_read_bytes: one per tier.
      expect(BUILD_KINDS.length * BUILD_METHODS.length).toBe(14);
      expect([...BUILD_TIERS]).toEqual(["database", "extract"]);
   });

   it("labels an incremental step with its mechanism and its closed reason code, one vocabulary for both", async () => {
      recordIncrementalStep("seed", "no_boundary");
      recordIncrementalStep("delta");
      recordIncrementalStep("seed", "head_mismatch", "extract");
      recordIncrementalStep("delta", undefined, "extract");
      expect(
         await harness.collectAttributes(
            "publisher_materialization_incremental_step_total",
         ),
      ).toEqual([
         { mechanism: "stored", step: "seed", reason: "no_boundary" },
         { mechanism: "stored", step: "delta", reason: "none" },
         { mechanism: "extract", step: "seed", reason: "head_mismatch" },
         { mechanism: "extract", step: "delta", reason: "none" },
      ]);
      expect(INCREMENTAL_STEP_REASONS).toContain("base_snapshot_missing");
      expect(INCREMENTAL_STEP_REASONS).not.toContain("ledger_unreadable");
      expect(INCREMENTAL_STEP_REASONS).not.toContain("ledger_unheld");
      expect([...INCREMENTAL_STEP_MECHANISMS]).toEqual(["stored", "extract"]);
   });

   it("labels an annotation finding by its severity", async () => {
      recordAnnotationFindings([
         { code: "persist-unknown-key", severity: "error" },
         { code: "persist-not-built", severity: "warn" },
      ]);
      expect(
         await harness.collectAttributes("publisher_annotation_findings_total"),
      ).toEqual([
         { code: "persist-unknown-key", severity: "error" },
         { code: "persist-not-built", severity: "warn" },
      ]);
   });

   it("counts an annotation finding with two codes once under each", async () => {
      recordAnnotationFindings([
         {
            code: "annotation-near-miss",
            codes: ["annotation-near-miss", "annotation-access-near-miss"],
            severity: "warn",
         },
      ]);
      expect(
         await harness.collectAttributes("publisher_annotation_findings_total"),
      ).toEqual([
         { code: "annotation-near-miss", severity: "warn" },
         { code: "annotation-access-near-miss", severity: "warn" },
      ]);
   });

   it("counts drop-table outcomes by tier and occasion, and connection-digest skips", async () => {
      recordDropTables("success", "extract", "caller");
      recordDropTables("failed", "database", "reclaim");
      recordConnectionDigestSkipped();

      expect(
         await harness.collectCounter(
            "publisher_materialization_drop_tables_total",
            { outcome: "failed", tier: "database", occasion: "reclaim" },
         ),
      ).toBe(1);
      expect(
         await harness.collectCounter(
            "publisher_materialization_drop_tables_total",
            { outcome: "success", tier: "extract", occasion: "caller" },
         ),
      ).toBe(1);
      expect(DROP_OCCASIONS).toEqual(["reclaim", "caller"]);
      expect(
         await harness.collectCounter(
            "publisher_materialization_connection_digest_skipped_total",
         ),
      ).toBe(1);
   });

   it("counts a served-copy source by the outcome resolved for it", async () => {
      recordServedCopyOutcome("partial", "inline_join_kept");
      recordServedCopyOutcome("declined", "column_types");
      const outcomes = (labels: Record<string, string>) =>
         harness.collectCounter("publisher_served_copy_outcome_total", labels);
      expect(
         await outcomes({ outcome: "partial", reason: "inline_join_kept" }),
      ).toBe(1);
      expect(
         await outcomes({ outcome: "declined", reason: "column_types" }),
      ).toBe(1);
      // Its own metric, in its own unit: never on the bind's.
      expect(
         await harness.collectCounter("publisher_served_copy_bind_total"),
      ).toBe(0);
      expect(
         Object.keys(
            (
               await harness.collectAttributes(
                  "publisher_served_copy_outcome_total",
               )
            )[0],
         ).sort(),
      ).toEqual(["outcome", "reason"]);
   });

   it("counts serving's binds by scope, outcome and reason", async () => {
      recordManifestBind("bound");
      recordManifestBind("timeout");
      recordSourceBound();
      recordSourceBound();
      recordSourceDeclined("build_plan_unavailable");
      const bind = (labels: Record<string, string>) =>
         harness.collectCounter("publisher_served_copy_bind_total", labels);
      expect(
         await bind({ scope: "manifest", outcome: "bound", reason: "none" }),
      ).toBe(1);
      expect(
         await bind({ scope: "manifest", outcome: "timeout", reason: "none" }),
      ).toBe(1);
      expect(
         await bind({ scope: "source", outcome: "bound", reason: "none" }),
      ).toBe(2);
      expect(
         await bind({
            scope: "source",
            outcome: "declined",
            reason: "build_plan_unavailable",
         }),
      ).toBe(1);
   });

   it("counts eligibility refusals", async () => {
      recordEligibilityRefused("reads_given");
      recordEligibilityRefused("free_parameter");

      expect(
         await harness.collectCounter(
            "publisher_materialization_eligibility_refused_total",
            { reason: "reads_given" },
         ),
      ).toBe(1);
   });
});

/**
 * One emission of every instrument `materialization_metrics.ts` declares,
 * read back through the harness. The list is checked against the file's own
 * instrument names, so an instrument added without a case here fails.
 */
const EMISSIONS: Record<string, () => void> = {
   publisher_query_walks_total: () => recordQueryWalk("scope"),
   publisher_materialization_runs_total: () =>
      recordMaterializationRun("auto", "success", 1),
   publisher_materialization_run_duration_ms: () =>
      recordMaterializationRun("orchestrated", "partial", 1),
   publisher_materialization_build_total: () =>
      recordBuildOutcome({
         kind: "persist",
         tier: "database",
         outcome: "built",
      }),
   publisher_materialization_build_duration_ms: () =>
      recordBuildDuration(1, {
         kind: "view",
         tier: "database",
         method: "full",
      }),
   publisher_materialization_build_read_bytes: () =>
      recordBuildReadBytes(1_000, "database"),
   publisher_annotation_findings_total: () =>
      recordAnnotationFindings([
         { code: "persist-not-built", severity: "warn" },
      ]),
   publisher_materialization_incremental_step_total: () =>
      recordIncrementalStep("seed", "forced"),
   publisher_materialization_build_plan_compute_duration_ms: () =>
      recordBuildPlanComputeDuration(1, "worker"),
   publisher_materialization_build_plan_compute_failed_total: () =>
      recordBuildPlanComputeFailed(),
   publisher_materialization_auto_load_total: () =>
      recordAutoLoadOutcome("success"),
   publisher_materialization_connection_digest_skipped_total: () =>
      recordConnectionDigestSkipped(),
   publisher_served_copy_bind_total: () => recordSourceBound(),
   publisher_served_copy_outcome_total: () =>
      recordServedCopyOutcome("partial", "inline_join_kept"),
   publisher_materialization_manifest_bind_degraded_total: () =>
      recordManifestBindDegraded(),
   publisher_materialization_shared_address_instructions_total: () =>
      recordSharedAddressInstructions(),
   publisher_materialization_table_collision_total: () =>
      recordTableCollision(),
   publisher_materialization_not_rerooted_total: () =>
      recordNotRerooted("database"),
   publisher_materialization_drop_tables_total: () =>
      recordDropTables("success", "database", "reclaim"),
   publisher_materialization_scheduled_fires_total: () =>
      recordScheduledFire("fired"),
   publisher_materialization_scheduler_fires_skipped_total: () =>
      recordSchedulerFireSkipped(),
   publisher_query_route_total: () =>
      recordQueryRoute("rollup", "used", "NONE"),
   publisher_query_answer_unproven_total: () => recordAnswerUnproven("rollup"),
   publisher_query_route_duration_ms: () => recordQueryRouteDuration(1, "live"),
   publisher_materialization_key_check_total: () =>
      recordKeyCheck("parent", "not_unique"),
   publisher_materialization_incompatible_detected_total: () =>
      recordIncompatibleDetected("bind", "column_retyped"),
   publisher_materialization_contract_capture_total: () =>
      recordContractCapture("database", "unread"),
   publisher_extract_build_attribution_skipped_total: () =>
      recordAttributionSkipped("tag_failed"),
   publisher_extract_refusals_total: () => recordExtractRefusal("refused"),
   publisher_materialization_eligibility_refused_total: () =>
      recordEligibilityRefused("authorize"),
   publisher_extract_column_type_mismatch_total: () =>
      recordStoredColumnTypeMismatch("serve", "number"),
   publisher_materialization_upstream_read_unchecked_total: () =>
      recordUpstreamReadUnchecked("chained"),
   publisher_materialization_rebind_total: () =>
      recordRebind("lapse", "success"),
   publisher_materialization_table_read_total: () =>
      recordTableReads("bind", "database", [{ columns: [] }]),
   publisher_materialization_read_retry_total: () =>
      recordReadRetry("database", "scheduled"),
   publisher_materialization_plan_omitted_total: () =>
      recordPlanOmissions([{ reason: "projection_failed" }]),
   publisher_materialization_plan_findings_total: () =>
      recordPlanFinding("connection_unresolved"),
   publisher_materialization_serve_verdicts_duration_ms: () =>
      recordServeVerdictsDuration(3, "computed"),
   publisher_served_copy_compile_duration_ms: () =>
      recordServedCopyCompile("served", "worker", "compiled", 12),
   publisher_materialization_pin_excluded_total: () =>
      recordPinExcluded("expired"),
   publisher_materialization_simulation_reads_total: () =>
      recordSimulationReads("timed_out", 2),
   publisher_materialization_schedules: () =>
      observeSchedules(() => ({
         armed: 1,
         due: 0,
         held: 0,
         stuck: 0,
         disarmed: 0,
         failing: 0,
      })),
};

/** Every instrument name `materialization_metrics.ts` passes to a lazy constructor. */
function declaredInstruments(): string[] {
   const text = readFileSync(
      path.join(__dirname, "materialization_metrics.ts"),
      "utf8",
   );
   return [
      ...text.matchAll(
         /(?:lazy(?:Counter|Histogram)|createObservableGauge)\(\s*"([a-z_]+)"/g,
      ),
   ].map((m) => m[1]);
}

describe("every materialization instrument", () => {
   let harness: MetricsHarness;

   beforeEach(async () => {
      harness = await startMetricsHarness();
      resetMaterializationTelemetryForTesting();
   });

   afterEach(async () => {
      resetMaterializationTelemetryForTesting();
      await harness.shutdown();
   });

   it("has an emission case for each instrument the module declares", () => {
      expect(Object.keys(EMISSIONS).sort()).toEqual(
         declaredInstruments().sort(),
      );
   });

   for (const [name, emit] of Object.entries(EMISSIONS)) {
      it(`emits ${name}`, async () => {
         emit();
         const points = await harness.collectAttributes(name);
         expect(points.length).toBeGreaterThan(0);
      });
   }

   it("labels key checks by kind and outcome from closed lists", async () => {
      for (const kind of KEY_CHECK_KINDS) {
         for (const outcome of KEY_CHECK_OUTCOMES)
            recordKeyCheck(kind, outcome);
      }
      expect(
         await harness.collectCounter(
            "publisher_materialization_key_check_total",
            { kind: "inline_join", outcome: "reused" },
         ),
      ).toBe(1);
      expect(
         await harness.collectAttributes(
            "publisher_materialization_key_check_total",
         ),
      ).toHaveLength(KEY_CHECK_KINDS.length * KEY_CHECK_OUTCOMES.length);
   });

   it("times a route by the leg that answered", async () => {
      recordQueryRouteDuration(4, "served");
      recordQueryRouteDuration(6, "served");
      expect(
         await harness.collectHistogram("publisher_query_route_duration_ms", {
            leg: "served",
         }),
      ).toMatchObject({ count: 2, sum: 10 });
   });
});

// Each label of the routing and bind counters is a closed union; adding a
// value is a reviewed change to these lists (Step 4 specification).
describe("the routing and bind label vocabularies", () => {
   it("names exactly the route counter's legs, outcomes and reasons", () => {
      expect([...ROUTE_LEGS]).toEqual([
         "view",
         "query",
         "rollup",
         "served",
         "live",
         "extract",
      ]);
      expect([...ROUTE_OUTCOMES]).toEqual([
         "used",
         "skipped",
         "fallback",
         "denied",
      ]);
      expect([...ROUTE_REASONS]).toEqual([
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
      ]);
   });

   it("names exactly the bind counter's scopes, outcomes and reasons", () => {
      expect([...BIND_SCOPES]).toEqual(["manifest", "source"]);
      expect([...BIND_OUTCOMES]).toEqual([
         "bound",
         "declined",
         "failed",
         "timeout",
         "unchanged",
      ]);
      expect([...SERVED_COPY_OUTCOMES]).toEqual(["partial", "declined"]);
      expect(["none", ...SOURCE_DECLINE_REASONS]).toEqual([
         "none",
         "build_plan_unavailable",
         "refused",
         "missing_table",
         "unquotable_name",
         "connection_mismatch",
         "address_moved",
         "compile_failed",
         "column_types",
         "no_declaration",
         "definition_not_parsed",
         "refinement_left_as_written",
         "pair_join_not_found",
         "pair_not_compiled",
         "fields_not_carried",
         "read_terms_not_kept",
         "inline_join_kept",
         "reroot_not_compiled",
         "classification_not_kept",
         "sql_embed_bare",
      ]);
   });
});

// The three labels filled from a value the code does not type closed: each
// a const list, anything else counted `other`, so the series stay bounded.
describe("labels filled from runtime values", () => {
   let harness: MetricsHarness;

   beforeEach(async () => {
      harness = await startMetricsHarness();
      resetMaterializationTelemetryForTesting();
   });

   afterEach(async () => {
      resetMaterializationTelemetryForTesting();
      await harness.shutdown();
   });

   it("keeps a listed value and counts any other as other", () => {
      const list = ["a", "b"] as const;
      expect(closedLabel(list, "a")).toBe("a");
      expect(closedLabel(list, "c")).toBe("other");
      expect(closedLabel(list, "")).toBe("other");
   });

   it("lists exactly the annotation finding codes their producers write, wherever they are written", () => {
      // Every code-shaped literal in the server's source, in any directory,
      // is either a code the metric lists or one of the other warnings',
      // each named below with why the metric never sees it. A code written
      // in a file no glob anticipated cannot reach the metric unlisted.
      const { literals } = codeSites();
      const counted = new Set<string>(ANNOTATION_FINDING_CODES);
      const unclassified = [...literals.keys()].filter(
         (c) => !counted.has(c) && !(c in OTHER_WARNING_CODES),
      );
      expect(unclassified).toEqual([]);
      // A code is counted or set aside, never both.
      expect(
         ANNOTATION_FINDING_CODES.filter((c) => c in OTHER_WARNING_CODES),
      ).toEqual([]);
      // Each listed code is written somewhere, as a literal or by a pinned
      // template, and so is each code set aside: neither list goes stale.
      const produced = new Set([...literals.keys(), ...templatedCodes()]);
      expect(ANNOTATION_FINDING_CODES.filter((c) => !produced.has(c))).toEqual(
         [],
      );
      expect(
         Object.keys(OTHER_WARNING_CODES).filter((c) => !produced.has(c)),
      ).toEqual([]);
   });

   it("builds a code from a template or a concatenation only where pinned, each to a listed code", () => {
      const { templates } = codeSites();
      expect(templates.sort()).toEqual(Object.keys(TEMPLATED).sort());
      // The pinned templates sit in readRouteTag, and expand to the codes
      // above only while every caller reads the `#@`, `#(column)` or
      // `#(materialize)` route.
      const callers = [...sourceFiles()].flatMap(([file, text]) =>
         [
            ...text.matchAll(
               /(?<!function )\breadRouteTag\(\s*[^,]+,\s*([^,)]+)/g,
            ),
         ].map((m) => `${file}: ${m[1].trim()}`),
      );
      expect(callers.length).toBeGreaterThan(0);
      for (const caller of callers) {
         expect(caller).toMatch(/: "(@|column|materialize)"$/);
      }
      for (const code of templatedCodes()) {
         expect(ANNOTATION_FINDING_CODES as readonly string[]).toContain(code);
      }
   });

   it("sets aside exactly the shared-address advisory, which a load does not count", () => {
      // Package.annotationFindingWarnings keeps only the no-merge_key
      // advisory of the incremental ones (annotation_findings_codes.spec.ts
      // proves it): the shared-address one is about the source's SQL, not
      // its annotation. It is the one code a producer of counted findings
      // writes that the metric does not list; a second would need its own
      // reason here.
      const setAside = Object.entries(OTHER_WARNING_CODES)
         .filter(([, why]) => why === SET_ASIDE)
         .map(([c]) => c);
      expect(setAside).toEqual([INCREMENTAL_SHARED_ADDRESS_CODE]);
      expect(ANNOTATION_FINDING_CODES as readonly string[]).not.toContain(
         INCREMENTAL_SHARED_ADDRESS_CODE,
      );
      expect(ANNOTATION_FINDING_CODES as readonly string[]).toContain(
         INCREMENTAL_NO_MERGE_KEY_CODE,
      );
      // One other code a counted producer writes is not a finding at all:
      // the planner's gate-join freshness warning, which the package lists
      // beside its findings, never through annotationFindingWarnings. Every
      // other code set aside is written outside the counted producers (the
      // annotation readers and the planners).
      const planWarnings = Object.entries(OTHER_WARNING_CODES)
         .filter(([, why]) => why === PLAN_WARNING)
         .map(([c]) => c);
      expect(planWarnings).toEqual([GATE_FIELD_THROUGH_JOIN_NO_FRESHNESS_CODE]);
      // The freshness checks are planner package warnings too, written in
      // plan/freshness_checks.ts and listed through the package's
      // warnings, never annotationFindingWarnings.
      const freshnessChecks = Object.entries(OTHER_WARNING_CODES)
         .filter(([, why]) => why === FRESHNESS_CHECK)
         .map(([c]) => c);
      expect(freshnessChecks).toHaveLength(7);
      const { literals } = codeSites();
      for (const [code, why] of Object.entries(OTHER_WARNING_CODES)) {
         if (
            why === SET_ASIDE ||
            why === PLAN_WARNING ||
            why === FRESHNESS_CHECK
         )
            continue;
         for (const file of literals.get(code) ?? []) {
            expect([code, COUNTED_PRODUCER.test(file)]).toEqual([code, false]);
         }
      }
   });

   it("lists each value once, and never other itself", () => {
      for (const list of [
         ANNOTATION_FINDING_CODES,
         INCOMPATIBLE_CODES,
         MISMATCH_DECLARED_TYPES,
      ] as readonly (readonly string[])[]) {
         expect(new Set(list).size).toBe(list.length);
         expect(list).not.toContain("other");
      }
   });

   it("counts an annotation finding's unlisted code as other", async () => {
      recordAnnotationFindings([
         { code: "persist-unknown-key", severity: "error" },
         { code: "a-code-from-a-future-release", severity: "warn" },
      ]);
      expect(
         await harness.collectAttributes("publisher_annotation_findings_total"),
      ).toEqual(
         expect.arrayContaining([
            { code: "persist-unknown-key", severity: "error" },
            { code: "other", severity: "warn" },
         ]),
      );
   });

   it("counts an incompatibility's unlisted code as other", async () => {
      for (const code of INCOMPATIBLE_CODES) {
         recordIncompatibleDetected("bind", code);
      }
      recordIncompatibleDetected("run", "not_a_code");
      const codes = (
         await harness.collectAttributes(
            "publisher_materialization_incompatible_detected_total",
         )
      ).map((p) => p.code);
      expect(codes.sort()).toEqual([...INCOMPATIBLE_CODES, "other"].sort());
   });

   it("counts a mismatch's unlisted declared type as other", async () => {
      recordStoredColumnTypeMismatch("serve", "timestamptz");
      recordStoredColumnTypeMismatch("build", "cast_failed");
      recordStoredColumnTypeMismatch("serve", "json");
      expect(
         (
            await harness.collectAttributes(
               "publisher_extract_column_type_mismatch_total",
            )
         )
            .map((p) => p.declared)
            .sort(),
      ).toEqual(["cast_failed", "other", "timestamptz"]);
   });
});

// The operator signals added with the plan findings: each label a closed
// list, each recorder counting what it is given and nothing for nothing.
describe("the rebind, read, retry, plan, verdict, compile, pin and simulation signals", () => {
   let harness: MetricsHarness;

   beforeEach(async () => {
      harness = await startMetricsHarness();
      resetMaterializationTelemetryForTesting();
   });

   afterEach(async () => {
      resetMaterializationTelemetryForTesting();
      await harness.shutdown();
   });

   it("names each new label's values", () => {
      expect([...REBIND_TRIGGERS]).toEqual([
         "store",
         "lapse",
         "capability",
         "catalog",
         "retry",
      ]);
      expect([...TABLE_READ_TRIGGERS]).toEqual(["bind", "run", "retry"]);
      expect([...TABLE_READ_OUTCOMES]).toEqual(["read", "unread", "timed_out"]);
      expect([...READ_RETRY_OUTCOMES]).toEqual([
         "scheduled",
         "recovered",
         "exhausted",
      ]);
      expect([...COMPILE_PLACES]).toEqual(["worker", "inline"]);
      expect([...PIN_EXCLUSION_REASONS]).toEqual(["expired"]);
      expect([...SIMULATION_READ_OUTCOMES]).toEqual([
         "read",
         "failed",
         "timed_out",
         "budget_spent",
      ]);
   });

   it("counts rebinds by trigger and outcome", async () => {
      recordRebind("store", "success");
      recordRebind("catalog", "failed");
      expect(
         await harness.collectAttributes(
            "publisher_materialization_rebind_total",
         ),
      ).toEqual(
         expect.arrayContaining([
            { trigger: "store", outcome: "success" },
            { trigger: "catalog", outcome: "failed" },
         ]),
      );
   });

   it("counts each table a read answered: read, unread, or timed out", async () => {
      recordTableReads("retry", "database", [
         { columns: [] },
         { unread: "timed_out" },
         { unread: "not_found" },
         { unread: "connection_failed" },
      ]);
      const read = (outcome: string) =>
         harness.collectCounter("publisher_materialization_table_read_total", {
            trigger: "retry",
            tier: "database",
            outcome,
         });
      expect(await read("read")).toBe(1);
      expect(await read("timed_out")).toBe(1);
      expect(await read("unread")).toBe(2);
   });

   it("counts retries by tier and outcome", async () => {
      recordReadRetry("database", "scheduled");
      recordReadRetry("database", "exhausted");
      expect(
         await harness.collectCounter(
            "publisher_materialization_read_retry_total",
            { tier: "database", outcome: "exhausted" },
         ),
      ).toBe(1);
   });

   it("counts plan omissions by their reason, an unknown one as other", async () => {
      recordPlanOmissions([
         { reason: "unkeyable" },
         { reason: "unkeyable" },
         { reason: "a_reason_from_a_later_release" },
      ]);
      const omitted = (reason: string) =>
         harness.collectCounter(
            "publisher_materialization_plan_omitted_total",
            { reason },
         );
      expect(await omitted("unkeyable")).toBe(2);
      expect(await omitted("other")).toBe(1);
   });

   it("times serve verdicts and served-copy compiles by their labels", async () => {
      recordServeVerdictsDuration(7, "failed");
      recordServedCopyCompile("rollup", "inline", "failed", 40);
      expect(
         await harness.collectHistogram(
            "publisher_materialization_serve_verdicts_duration_ms",
            { outcome: "failed" },
         ),
      ).toMatchObject({ count: 1, sum: 7 });
      expect(
         await harness.collectHistogram(
            "publisher_served_copy_compile_duration_ms",
            { leg: "rollup", where: "inline", outcome: "failed" },
         ),
      ).toMatchObject({ count: 1, sum: 40 });
   });

   it("counts a simulation's reads, nothing for none, and nothing with metrics suppressed", async () => {
      recordSimulationReads("read", 0);
      await withoutMetrics(async () => recordSimulationReads("failed", 5));
      recordSimulationReads("budget_spent", 3);
      expect(
         await harness.collectAttributes(
            "publisher_materialization_simulation_reads_total",
         ),
      ).toEqual([{ outcome: "budget_spent" }]);
      expect(
         await harness.collectCounter(
            "publisher_materialization_simulation_reads_total",
         ),
      ).toBe(3);
   });
});

describe("which source declines still serve the source", () => {
   it("is exactly the served copy's one partial reason", () => {
      expect(SOURCE_DECLINE_REASONS.filter(servesInPart)).toEqual([
         "inline_join_kept",
      ]);
   });
});

describe("one served-copy outcome per source per compile", () => {
   const ids = (...xs: string[]) => new Set(xs);
   it("counts a source with a partial reason twice once, while it is re-rooted", () => {
      expect(
         servedCopyOutcomes(
            [
               { sourceID: "s", reason: "inline_join_kept" },
               { sourceID: "s", reason: "inline_join_kept" },
            ],
            ids("s"),
         ),
      ).toEqual([{ outcome: "partial", reason: "inline_join_kept" }]);
   });

   it("declines a source that is partial and then dropped", () => {
      expect(
         servedCopyOutcomes(
            [{ sourceID: "s", reason: "inline_join_kept" }],
            ids(),
         ),
      ).toEqual([{ outcome: "declined", reason: "inline_join_kept" }]);
   });

   it("lets declined beat partial on one source, by its leaving-out reason", () => {
      expect(
         servedCopyOutcomes(
            [
               { sourceID: "s", reason: "inline_join_kept" },
               { sourceID: "s", reason: "classification_not_kept" },
            ],
            ids("s"),
         ),
      ).toEqual([{ outcome: "declined", reason: "classification_not_kept" }]);
   });

   it("keeps sources apart, and counts a problem naming no source on its own", () => {
      expect(
         servedCopyOutcomes(
            [
               { sourceID: "a", reason: "inline_join_kept" },
               { sourceName: "b", reason: "column_types" },
               { reason: "compile_failed" },
            ],
            ids("a"),
         ),
      ).toEqual([
         { outcome: "declined", reason: "compile_failed" },
         { outcome: "partial", reason: "inline_join_kept" },
         { outcome: "declined", reason: "column_types" },
      ]);
   });
});

// The annotation finding codes against the source that writes them: a code
// is `<family>-<words>`, written as a string literal or, where pinned, built
// by a template.
const CODE_FAMILY =
   "(?:persist|materialize|rollup|preaggregate|annotation|materialization|deprecated|column|incremental)";

/** The producers of the findings the metric counts: the readers, the registry's placement checks, the D1 note-shape checks, the `#(column)` and index checks, the `query_metadata` reader and the planners. */
const COUNTED_PRODUCER =
   /^service\/(?:core\/annotations\/(?:annotation_reader|annotation_placement|column_note|dbmeta_note|description_note|index_note|note_shape_findings)|model\/annotation_near_miss|governance\/filter|materialization\/domain\/query_metadata_group)\.ts$|^service\/materialization\/plan\//;

const SET_ASIDE =
   "a counted producer writes it, and Package.annotationFindingWarnings leaves it out";
const DEPRECATION = "a deprecation lint on the package's warnings";
const SERVE_VERDICT =
   "a serve verdict's warning, about a table, not an annotation";
const RUN_CHECK = "an incremental build's check, found by a run";
const BOUND = "a warning on what is bound, found by a build or a bind";
const PLAN_WARNING =
   "a planner's package warning, listed beside the findings, not one of them";
const HOST_INPUT_DEPRECATION =
   "a deprecated host input's log and run-metadata code, not a package warning";
const FRESHNESS_CHECK =
   "a freshness check's package warning (plan/freshness_checks.ts), about how settings fit together";

/**
 * The codes a producer writes that the annotation-findings metric never
 * sees, each with why. Every other code-shaped literal is listed in
 * ANNOTATION_FINDING_CODES.
 */
const OTHER_WARNING_CODES: Readonly<Record<string, string>> = {
   "incremental-shared-address": SET_ASIDE,
   "deprecated-malloynb-notebook": DEPRECATION,
   // A deprecated host input (0.28.0, refusal planned for 0.31.0): logged
   // once per lineage and counted in publisher_deprecated_usage_total.
   "deprecated-stored-entry-without-generation": HOST_INPUT_DEPRECATION,
   "materialization-unreachable": SERVE_VERDICT,
   "materialization-connection-cannot-hold-table": SERVE_VERDICT,
   "materialization-contract-missing": SERVE_VERDICT,
   "materialization-table-incompatible": SERVE_VERDICT,
   "materialization-answer-unproven":
      "a query answered live at run time, not an annotation",
   "materialization-summary": "the summary line `check` prints, not a warning",
   "incremental-late-rows": RUN_CHECK,
   "incremental-merge-key-not-unique": RUN_CHECK,
   "incremental-check-failed": RUN_CHECK,
   "materialize-extension-generation-unproven": RUN_CHECK,
   "persist-reads-current-time": BOUND,
   "materialize-reads-current-time": BOUND,
   "rollup-join-one-key-repeated": BOUND,
   "gate-field-through-join-no-freshness": PLAN_WARNING,
   // The freshness checks (plan/freshness_checks.ts): package warnings
   // about how a package's freshness settings fit together.
   "freshness-schedule-with-window": FRESHNESS_CHECK,
   "freshness-reader-fresher-than-input": FRESHNESS_CHECK,
   "freshness-key-on-follower": FRESHNESS_CHECK,
   "freshness-shared-table-mismatch": FRESHNESS_CHECK,
   "freshness-max-below-window": FRESHNESS_CHECK,
   "freshness-fallback-not-allowed": FRESHNESS_CHECK,
   "freshness-max-below-schedule-gap": FRESHNESS_CHECK,
   "materialization-key-unknown":
      "a publisher.json check on the package's warnings, not an annotation",
   "materialization-plan-rederive-failed":
      "a re-derivation of the build plan a run asked for that failed",
};

/**
 * The codes built by a template, by `<file>: <template>`, and what each
 * writes. Both sit in readRouteTag, whose every caller reads the `#@` route
 * (checked where they are), so each writes its `persist-` code alone.
 */
const TEMPLATED: Readonly<Record<string, readonly string[]>> = {
   'service/core/annotations/annotation_reader.ts: `${route === "@" ? "persist" : route}-retired-key`':
      ["persist-retired-key", "materialize-retired-key"],
   "service/core/annotations/annotation_reader.ts: `${routeCodeWord(route)}-unknown-key`":
      ["persist-unknown-key", "column-unknown-key", "materialize-unknown-key"],
   "service/core/annotations/annotation_placement.ts: `${routeCodeWord(route)}-invalid`":
      invalidCodes().filter((c) => c.endsWith("-invalid")),
   // A route that attached somewhere until a release: `#(markdown)`.
   "service/core/annotations/annotation_placement.ts: `${routeCodeWord(route)}-misplaced`":
      invalidCodes().filter((c) => c.endsWith("-misplaced")),
   "service/core/annotations/annotation_placement.ts: `${routeCodeWord(route)}-unparseable`":
      parseCodes(),
   // assertNoEmptyGates: a gate note with no condition, on either gate route.
   "service/governance/authorize.ts: `${routeCodeWord(route)}-invalid`": [
      "authorize-invalid",
      "access-filter-invalid",
   ],
   "service/core/annotations/annotation_reader.ts: `deprecated-${word}`":
      deprecatedRouteCodes().filter((c) => c.startsWith("deprecated-")),
   "service/core/annotations/annotation_reader.ts: `${word}-retired`":
      deprecatedRouteCodes().filter((c) => c.endsWith("-retired")),
   'service/core/annotations/annotation_reader.ts: `${tag.replaceAll("_", "-")}-unknown-key`':
      ownedTagCodes().filter(
         (c) =>
            c.endsWith("-unknown-key") && c !== GIVEN_CONTROL_UNKNOWN_KEY_CODE,
      ),
   'service/core/annotations/annotation_placement.ts: `${tag.replaceAll("_", "-")}-misplaced`':
      ownedTagCodes().filter(
         (c) => c.endsWith("-misplaced") && c !== GIVEN_CONTROL_MISPLACED_CODE,
      ),
   "service/core/annotations/note_shape_findings.ts: `${routeCodeWord(route)}-bad-value`":
      oneRoutePerLineCodes(),
};

/** The words after a listed code's family, for a template outside the producers. */
function knownSuffixes(): string {
   return [
      ...new Set(
         ANNOTATION_FINDING_CODES.map((c) =>
            c.replace(new RegExp(`^${CODE_FAMILY}-`), ""),
         ),
      ),
   ].join("|");
}

function templatedCodes(): string[] {
   return Object.values(TEMPLATED).flat();
}

/**
 * The server's source, by its path under src/, comment lines and trailing
 * comments dropped: every non-spec file but the generated API types, the
 * test helpers and the metrics module, whose list is what is checked.
 */
function sourceFiles(): Map<string, string> {
   const out = new Map<string, string>();
   const files = readdirSync(__dirname, { recursive: true }) as string[];
   for (const file of files.map((f) => f.split(path.sep).join("/")).sort()) {
      if (
         !file.endsWith(".ts") ||
         file.endsWith(".spec.ts") ||
         file.endsWith(".d.ts") ||
         file.startsWith("test_helpers/") ||
         file === "api.ts" ||
         file === "materialization_metrics.ts"
      ) {
         continue;
      }
      const text = readFileSync(path.join(__dirname, file), "utf8")
         .split(/\r?\n/)
         .filter((line) => !/^\s*(?:\/\/|\/\*|\*)/.test(line))
         // A deprecation register row's id (`id: "persist-origin"`) names the
         // row, not a finding code; its warning codes are still read.
         .filter(
            (line) =>
               file !== "deprecations/registry.ts" || !/^\s*id: "/.test(line),
         )
         .map((line) => line.replace(/\s\/\/\s.*$/, ""))
         // So does the id a guard's generic refusal is read by.
         .map((line) =>
            line.replace(/guardRefusal\("[^"]*"\)/g, "guardRefusal()"),
         )
         .join("\n");
      out.set(file, text);
   }
   return out;
}

/**
 * Every code-shaped literal and the files that write it, and every site
 * that builds one by a template or a concatenation (`<file>: <text>`).
 */
function codeSites(): {
   literals: Map<string, string[]>;
   templates: string[];
} {
   const literal = new RegExp(`"(${CODE_FAMILY}-[a-z-]*[a-z])"`, "g");
   // In a counted producer, any `code: "<words>-<words>"`, whatever its
   // first word: a finding with a new prefix is still a finding.
   const codeField = /\bcode:\s*"([a-z][a-z0-9]*(?:-[a-z0-9]+)+)"/g;
   // And any `<NAME>_CODE = "<words>-<words>"` constant there.
   const codeConstant = /_CODE\s*=\s*"([a-z][a-z0-9-]+)"/g;
   // A template or a concatenation that fills in part of a code: a word
   // joined by a hyphen to a filled-in part, whatever the words are.
   const builtTail = /\$\{\}(?:-[a-z0-9]+)+`$/;
   const builtHead = /^`[a-z][a-z0-9]*(?:-[a-z0-9]+)*-\$\{\}/;
   const builtHeadFamily = new RegExp(`^\`${CODE_FAMILY}-`);
   const concatenated = /"[a-z][a-z0-9]*-"\s*\+|\+\s*"(?:-[a-z0-9]+)+"/g;
   const familyConcatenated = new RegExp(
      `"${CODE_FAMILY}-"\\s*\\+|\\+\\s*"-(?:${knownSuffixes()})"`,
      "g",
   );
   const literals = new Map<string, string[]>();
   const templates = new Set<string>();
   const add = (code: string, file: string) => {
      const files = literals.get(code) ?? [];
      if (!files.includes(file)) literals.set(code, [...files, file]);
   };
   for (const [file, text] of sourceFiles()) {
      const counted = COUNTED_PRODUCER.test(file);
      for (const m of text.matchAll(literal)) add(m[1], file);
      if (counted) {
         for (const m of text.matchAll(codeField)) add(m[1], file);
         for (const m of text.matchAll(codeConstant)) add(m[1], file);
      }
      for (const [template] of text.matchAll(/`(?:[^`\\]|\\.)*`/g)) {
         if (!template.includes("${")) continue;
         const shape = template.replace(/\$\{(?:[^{}]|\{[^{}]*\})*\}/g, "${}");
         // A code is lowercase words and hyphens, whatever fills it in.
         if (!/^`[a-z0-9${}-]+`$/.test(shape)) continue;
         // Every code-shaped template in a counted producer; elsewhere one
         // in a code family's spelling.
         const built = counted
            ? builtHead.test(shape) || builtTail.test(shape)
            : builtHeadFamily.test(shape) ||
              new RegExp(`-(?:${knownSuffixes()})\`$`).test(shape);
         if (built) templates.add(`${file}: ${template}`);
      }
      for (const [joined] of text.matchAll(
         counted ? concatenated : familyConcatenated,
      )) {
         templates.add(`${file}: ${joined}`);
      }
   }
   return { literals, templates: [...templates] };
}
