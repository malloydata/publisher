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
   recordQueryWalk,
   recordAnnotationFindings,
   recordAttributionSkipped,
   recordAutoLoadOutcome,
   recordBuildDuration,
   recordBuildOutcome,
   recordBuildPlanComputeDuration,
   recordBuildPlanComputeFailed,
   recordBuildReadBytes,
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
   recordStorageTableRetained,
   recordChainedStorageBuild,
   recordConnectionDigestSkipped,
   recordDropTables,
   recordEligibilityRefused,
   recordMaterializationRun,
   recordBuildColumnsLeftOut,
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
         tier: "storage",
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
            tier: "storage",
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
         tier: "storage",
         method: "delta",
      });
      const histogram = await harness.collectHistogram(
         "publisher_materialization_build_duration_ms",
         { kind: "materialize", tier: "storage", method: "delta" },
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
      recordBuildReadBytes(null, "storage");
      recordBuildReadBytes(undefined, "storage");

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
      ]);
      expect([...BUILD_TIERS]).toEqual(["database", "storage"]);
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
      ]);
      expect(INCREMENTAL_STEP_REASONS).toHaveLength(19);

      // build_total: failure_class is none for the four other outcomes, and
      // one of the four failure classes when failed: 6 x 2 x (4 + 4) = 96.
      const failedClasses = FAILURE_CLASSES.length - 1;
      const notFailed = BUILD_OUTCOMES.length - 1;
      expect(
         BUILD_KINDS.length * BUILD_TIERS.length * (notFailed + failedClasses),
      ).toBe(96);
      // build_duration_ms: 6 x 2 x 2 = 24; build_read_bytes: 2.
      expect(
         BUILD_KINDS.length * BUILD_TIERS.length * BUILD_METHODS.length,
      ).toBe(24);
      expect(BUILD_TIERS.length).toBe(2);
   });

   it("counts a retained storage table with no destination label", async () => {
      recordStorageTableRetained();
      expect(
         await harness.collectAttributes(
            "publisher_storage_tables_retained_total",
         ),
      ).toEqual([{}]);
   });

   it("labels an incremental step with its closed reason code", async () => {
      recordIncrementalStep("seed", "no_boundary");
      recordIncrementalStep("delta");
      expect(
         await harness.collectAttributes(
            "publisher_materialization_incremental_step_total",
         ),
      ).toEqual([
         { step: "seed", reason: "no_boundary" },
         { step: "delta", reason: "none" },
      ]);
   });

   it("labels an annotation finding by outcome in the warning suffixes' words", async () => {
      recordAnnotationFindings([
         { code: "persist-unknown-key", severity: "error" },
         { code: "persist-not-built", severity: "warn" },
      ]);
      expect(
         await harness.collectAttributes("publisher_annotation_findings_total"),
      ).toEqual([
         { code: "persist-unknown-key", outcome: "invalid" },
         { code: "persist-not-built", outcome: "not_built" },
      ]);
   });

   it("counts drop-table outcomes by tier and occasion, and connection-digest skips", async () => {
      recordDropTables("success", "storage", "delete");
      recordDropTables("failure", "database", "reclaim");
      recordConnectionDigestSkipped();

      expect(
         await harness.collectCounter(
            "publisher_materialization_drop_tables_total",
            { outcome: "failure", tier: "database", occasion: "reclaim" },
         ),
      ).toBe(1);
      expect(
         await harness.collectCounter(
            "publisher_materialization_drop_tables_total",
            { outcome: "success", tier: "storage", occasion: "delete" },
         ),
      ).toBe(1);
      expect(DROP_OCCASIONS).toEqual(["delete", "reclaim", "caller"]);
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
      recordManifestBind("success");
      recordManifestBind("timeout");
      recordSourceBound();
      recordSourceBound();
      recordSourceDeclined("build_plan_unavailable");
      const bind = (labels: Record<string, string>) =>
         harness.collectCounter("publisher_served_copy_bind_total", labels);
      expect(
         await bind({ scope: "manifest", outcome: "success", reason: "none" }),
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

   it("counts chained storage builds labeled by outcome", async () => {
      recordChainedStorageBuild("parent_reuse");
      recordChainedStorageBuild("parent_reuse");
      recordChainedStorageBuild("strict_refused");

      expect(
         await harness.collectCounter("publisher_storage_chained_build_total", {
            outcome: "parent_reuse",
         }),
      ).toBe(2);
      expect(
         await harness.collectCounter("publisher_storage_chained_build_total", {
            outcome: "strict_refused",
         }),
      ).toBe(1);
   });

   it("counts eligibility refusals and columns a build left out", async () => {
      recordEligibilityRefused("given");
      recordEligibilityRefused("free_parameter");
      recordBuildColumnsLeftOut("array");

      expect(
         await harness.collectCounter(
            "publisher_materialization_eligibility_refused_total",
            { reason: "given" },
         ),
      ).toBe(1);
      expect(
         await harness.collectCounter(
            "publisher_storage_build_columns_left_out_total",
            { kind: "array" },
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
      recordBuildDuration(1, { kind: "view", tier: "storage", method: "full" }),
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
      recordNotRerooted("storage"),
   publisher_materialization_drop_tables_total: () =>
      recordDropTables("success", "database", "reclaim"),
   publisher_materialization_scheduled_fires_total: () =>
      recordScheduledFire("fired"),
   publisher_materialization_scheduler_fires_skipped_total: () =>
      recordSchedulerFireSkipped(),
   publisher_query_route_total: () =>
      recordQueryRoute("rollup", "used", "NONE"),
   publisher_query_route_duration_ms: () => recordQueryRouteDuration(1, "live"),
   publisher_materialization_key_check_total: () =>
      recordKeyCheck("parent", "not_unique"),
   publisher_materialization_incompatible_detected_total: () =>
      recordIncompatibleDetected("bind", "column_retyped"),
   publisher_materialization_contract_capture_total: () =>
      recordContractCapture("storage", "unread"),
   publisher_storage_tables_retained_total: () => recordStorageTableRetained(),
   publisher_storage_build_attribution_skipped_total: () =>
      recordAttributionSkipped("tag_failed"),
   publisher_materialization_eligibility_refused_total: () =>
      recordEligibilityRefused("authorize"),
   publisher_storage_build_columns_left_out_total: () =>
      recordBuildColumnsLeftOut("unrecognized"),
   publisher_storage_column_type_mismatch_total: () =>
      recordStoredColumnTypeMismatch("serve", "number"),
   publisher_storage_chained_build_total: () =>
      recordChainedStorageBuild("parent_reuse"),
   publisher_materialization_upstream_read_unchecked_total: () =>
      recordUpstreamReadUnchecked("chained"),
   publisher_materialization_rebind_total: () =>
      recordRebind("lapse", "success"),
   publisher_materialization_table_read_total: () =>
      recordTableReads("bind", "database", [{ columns: [] }]),
   publisher_materialization_read_retry_total: () =>
      recordReadRetry("storage", "scheduled"),
   publisher_materialization_plan_omitted_total: () =>
      recordPlanOmissions([{ reason: "projection_failed" }]),
   publisher_materialization_plan_findings_total: () =>
      recordPlanFinding("connection_unresolved"),
   publisher_materialization_serve_verdicts_duration_ms: () =>
      recordServeVerdictsDuration(3, "computed"),
   publisher_served_copy_compile_duration_ms: () =>
      recordServedCopyCompile("served", "worker", "compiled", 12),
   publisher_materialization_pin_excluded_total: () =>
      recordPinExcluded("stale"),
   publisher_materialization_simulation_reads_total: () =>
      recordSimulationReads("timed_out", 2),
};

/** Every instrument name `materialization_metrics.ts` passes to a lazy constructor. */
function declaredInstruments(): string[] {
   const text = readFileSync(
      path.join(__dirname, "materialization_metrics.ts"),
      "utf8",
   );
   return [...text.matchAll(/lazy(?:Counter|Histogram)\(\s*"([a-z_]+)"/g)].map(
      (m) => m[1],
   );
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
         "CROSS_CONNECTION",
         "COUNT_SEMANTICS",
         "COMPARISON_SEMANTICS",
         "STALE",
         "READ_FAILED",
      ]);
   });

   it("names exactly the bind counter's scopes, outcomes and reasons", () => {
      expect([...BIND_SCOPES]).toEqual(["manifest", "source"]);
      expect([...BIND_OUTCOMES]).toEqual([
         "success",
         "failure",
         "timeout",
         "unchanged",
         "bound",
         "declined",
      ]);
      expect([...SERVED_COPY_OUTCOMES]).toEqual(["partial", "declined"]);
      expect(["none", ...SOURCE_DECLINE_REASONS]).toEqual([
         "none",
         "build_plan_unavailable",
         "refused",
         "missing_table",
         "unquotable_name",
         "connection_mismatch",
         "compile_failed",
         "cross_connection_unbuilt",
         "column_types",
         "no_declaration",
         "definition_not_parsed",
         "refinement_left_as_written",
         "pair_join_not_found",
         "pair_not_compiled",
         "fields_not_carried",
         "read_terms_not_kept",
         "cross_connection_join",
         "inline_join_kept",
         "reroot_not_compiled",
         "classification_not_kept",
         "sql_embed_cross_connection",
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
      // above only while every caller reads the `#@` route.
      const callers = [...sourceFiles()].flatMap(([file, text]) =>
         [
            ...text.matchAll(
               /(?<!function )\breadRouteTag\(\s*[^,]+,\s*([^,)]+)/g,
            ),
         ].map((m) => `${file}: ${m[1].trim()}`),
      );
      expect(callers.length).toBeGreaterThan(0);
      for (const caller of callers) expect(caller).toEndWith(': "@"');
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
      const { literals } = codeSites();
      for (const [code, why] of Object.entries(OTHER_WARNING_CODES)) {
         if (why === SET_ASIDE || why === PLAN_WARNING) continue;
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
            { code: "persist-unknown-key", outcome: "invalid" },
            { code: "other", outcome: "not_built" },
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
               "publisher_storage_column_type_mismatch_total",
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
      expect([...PIN_EXCLUSION_REASONS]).toEqual(["stale"]);
      expect([...SIMULATION_READ_OUTCOMES]).toEqual([
         "read",
         "failed",
         "timed_out",
         "budget_spent",
      ]);
   });

   it("counts rebinds by trigger and outcome", async () => {
      recordRebind("store", "success");
      recordRebind("catalog", "failure");
      expect(
         await harness.collectAttributes(
            "publisher_materialization_rebind_total",
         ),
      ).toEqual(
         expect.arrayContaining([
            { trigger: "store", outcome: "success" },
            { trigger: "catalog", outcome: "failure" },
         ]),
      );
   });

   it("counts each table a read answered: read, unread, or timed out", async () => {
      recordTableReads("retry", "storage", [
         { columns: [] },
         { unread: "timed_out" },
         { unread: "not_found" },
         { unread: "connection_failed" },
      ]);
      const read = (outcome: string) =>
         harness.collectCounter("publisher_materialization_table_read_total", {
            trigger: "retry",
            tier: "storage",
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
   it("is exactly the served copy's two partial reasons", () => {
      expect(SOURCE_DECLINE_REASONS.filter(servesInPart)).toEqual([
         "cross_connection_join",
         "inline_join_kept",
      ]);
   });
});

describe("one served-copy outcome per source per compile", () => {
   const ids = (...xs: string[]) => new Set(xs);
   it("counts a source with two partial reasons once, while it is re-rooted", () => {
      expect(
         servedCopyOutcomes(
            [
               { sourceID: "s", reason: "inline_join_kept" },
               { sourceID: "s", reason: "inline_join_kept" },
               { sourceID: "s", reason: "cross_connection_join" },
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
               { sourceID: "s", reason: "cross_connection_join" },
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
               { reason: "cross_connection_unbuilt" },
            ],
            ids("a"),
         ),
      ).toEqual([
         { outcome: "declined", reason: "cross_connection_unbuilt" },
         { outcome: "partial", reason: "inline_join_kept" },
         { outcome: "declined", reason: "column_types" },
      ]);
   });
});

// The annotation finding codes against the source that writes them: a code
// is `<family>-<words>`, written as a string literal or, where pinned, built
// by a template. `stored-strings` is the family of the one bound-table
// warning about how a stored table compares strings, so its code is read
// here too and must be listed (it is set aside, below).
const CODE_FAMILY =
   "(?:persist|materialize|rollup|preaggregate|annotation|materialization|deprecated|stored-strings)";

/** The producers of the findings the metric counts: the readers and the planners. */
const COUNTED_PRODUCER =
   /^service\/(?:annotation_reader|annotation_near_miss)\.ts$|^service\/materialization\/plan\//;

const SET_ASIDE =
   "a counted producer writes it, and Package.annotationFindingWarnings leaves it out";
const DEPRECATION = "a deprecation lint on the package's warnings";
const SERVE_VERDICT =
   "a serve verdict's warning, about a table, not an annotation";
const RUN_CHECK = "an incremental build's check, found by a run";
const BOUND = "a warning on what is bound, found by a build or a bind";
const PLAN_WARNING =
   "a planner's package warning, listed beside the findings, not one of them";

/**
 * The codes a producer writes that the annotation-findings metric never
 * sees, each with why. Every other code-shaped literal is listed in
 * ANNOTATION_FINDING_CODES.
 */
const OTHER_WARNING_CODES: Readonly<Record<string, string>> = {
   "persist-incremental-shared-address": SET_ASIDE,
   "deprecated-filter-annotation": DEPRECATION,
   "deprecated-malloynb-notebook": DEPRECATION,
   "materialization-unreachable": SERVE_VERDICT,
   "materialization-destination-missing": SERVE_VERDICT,
   "materialization-connection-cannot-hold-table": SERVE_VERDICT,
   "materialization-contract-missing": SERVE_VERDICT,
   "materialization-table-incompatible": SERVE_VERDICT,
   "materialization-summary": "the summary line `check` prints, not a warning",
   "persist-incremental-late-rows": RUN_CHECK,
   "persist-incremental-merge-key-not-unique": RUN_CHECK,
   "persist-incremental-check-failed": RUN_CHECK,
   "materialize-extension-generation-unproven": RUN_CHECK,
   "persist-reads-current-time": BOUND,
   "rollup-join-one-key-repeated": BOUND,
   "stored-strings-compare-unknown": BOUND,
   "gate-field-through-join-no-freshness": PLAN_WARNING,
};

/**
 * The codes built by a template, by `<file>: <template>`, and what each
 * writes. Both sit in readRouteTag, whose every caller reads the `#@` route
 * (checked where they are), so each writes its `persist-` code alone.
 */
const TEMPLATED: Readonly<Record<string, readonly string[]>> = {
   'service/annotation_reader.ts: `${route === "@" ? "persist" : route}-retired-key`':
      ["persist-retired-key"],
   "service/annotation_reader.ts: `${codeRouteOf(route)}-unknown-key`": [
      "persist-unknown-key",
   ],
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
         .split("\n")
         .filter((line) => !/^\s*(?:\/\/|\/\*|\*)/.test(line))
         .map((line) => line.replace(/\s\/\/\s.*$/, ""))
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
