// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The run and build events of materialization (the telemetry specification
 * in docs/materialization-v2-plan.md): `materialization.run.started` and `.run.finished` around a
 * run, `materialization.build.finished` and `.build.failed` per source, and the
 * build counters and histograms beside them. Each log is one call with the
 * event name as its message, so a pipeline can key on it; `runId` (the run's
 * materialization id) and `sourceEntityId` (a digest) join it to the run's
 * record, which holds the rest.
 *
 * Never on an event or a label: row values, given values, gate text, SQL, a
 * driver's message (it can quote SQL; reduced to {@link errorCodeOf}, with
 * only the runtime's own text for a timeout or abort beside it),
 * storage aliases or destination locations, credentials. A host-assigned table
 * name is left off too: only a name Publisher made is logged.
 *
 * Surface: {@link RunTelemetry} and {@link withRunTelemetry} around a run, the
 * `report*` functions per source, the label helpers, and every other counter
 * a run records, re-exported: the rest of `run/` imports no metric itself.
 */

import { AsyncLocalStorage } from "async_hooks";
import { causeChain } from "../../../driver_errors";
import { errorCodeOf, runtimeErrorTextOf } from "../../../error_code";
import { logger } from "../../../logger";
import type { StoredTableFacts } from "../domain/extract_generation";
import { entryGeneration } from "../domain/generation";
import type { EligibilityRefusals, PackagePlan } from "../domain/package_plan";
import type { PlanDiagnostic } from "../domain/plan_diagnostic";
import {
   type BuildKind,
   type BuildMethod,
   type BuildTier,
   type FailureClass,
   type MaterializationMode,
   type MaterializationOutcome,
   recordBuildDuration,
   recordBuildOutcome,
   recordBuildPlanComputeDuration,
   recordBuildPlanComputeFailed,
   recordBuildReadBytes,
   recordConnectionDigestSkipped,
   recordDropTables as recordDropTablesMetric,
   type DropOccasion,
   recordEligibilityRefused,
   recordMaterializationRun,
   recordPlanFinding,
   recordPlanOmissions,
} from "../../../materialization_metrics";
import type { BuildPlan as WireBuildPlan } from "../domain/types";
import type { Materialization } from "../../../storage/DatabaseInterface";
import {
   isPersistedQuerySourceID,
   PERSISTED_VIEW_COMPANION_SUFFIX,
   type TablePlan,
} from "../domain/table_plans";
import {
   type BuildPlan,
   type ManifestEntry,
   type SourceFailure,
} from "../domain/types";
import {
   emitEvent,
   type EventAttributes,
   jsonAttribute,
} from "../../logs/events";
import { BilledReadNotCapturedError } from "./billed_read_error";

/**
 * Whether a failed build may be retried (`BuildRetryable`,
 * build_failure_class.ts), restated so every run module this one is read by
 * can be: run/ counts through here, so it imports no run module back.
 */
type BuildRetryable = boolean | undefined;

/** The run's planned tables (`RunPlan.tables`), as a build's kind reads them. */
type PlannedTables = { tables: Readonly<Record<string, TablePlan>> };

// The run's other counters. run/ counts through this module alone (lint row
// H7), so what a run emits is read in one place.
export {
   recordAttributionSkipped,
   recordAutoLoadOutcome,
   recordContractCapture,
   recordEligibilityRefused,
   recordIncrementalStep,
   recordKeyCheck,
   observeSchedules,
   recordManifestBindDegraded,
   recordRebind,
   recordScheduledFire,
   recordSchedulerFireSkipped,
   recordSharedAddressInstructions,
   recordStoredColumnTypeMismatch,
   recordTableCollision,
   recordUpstreamReadUnchecked,
} from "../../../materialization_metrics";

/** What started a run, on `materialization.run.started`. */
export const RUN_TRIGGERS = [
   "schedule",
   "api",
   "auto",
   "orchestrator",
] as const;
type RunTrigger = (typeof RUN_TRIGGERS)[number];

/**
 * A run's trigger: the scheduler's fire, else a host's instructed run, else a
 * run a publish started, else an explicit request.
 */
export function runTriggerOf(args: {
   trigger: "on_demand" | "scheduler";
   runContextTrigger?: string;
   orchestrated: boolean;
}): RunTrigger {
   if (args.trigger === "scheduler" || args.runContextTrigger === "scheduler") {
      return "schedule";
   }
   if (args.orchestrated) return "orchestrator";
   if (args.runContextTrigger === "publish") return "auto";
   return "api";
}

/**
 * What one planned source's build makes (see {@link BuildKind}): its table's
 * kind, fixed at plan. A source this compile did not plan (the load's plan
 * can list one the run's own compile does not) is read as a persisted view
 * by its generated companion's sourceID, else as `persist`.
 */
export function buildKindOf(
   compiled: PlannedTables,
   sourceID: string | undefined,
): BuildKind {
   if (sourceID === undefined) return "persist";
   // A persisted query's table is planned as a view's; it reports as a query.
   if (isPersistedQuerySourceID(sourceID)) return "query";
   const table = compiled.tables[sourceID];
   if (table) return table.kind;
   if (sourceID.endsWith(PERSISTED_VIEW_COMPANION_SUFFIX)) return "view";
   return "persist";
}

/**
 * Each planned content address's kind, for a source the run carried forward
 * and so knows only by address. A base and its `extend` share an address and
 * a kind; an address the plan does not list is left to the caller.
 */
export function buildKindsByAddress(
   compiled: PlannedTables,
   plan: Pick<BuildPlan, "sources"> | null | undefined,
): Map<string, BuildKind> {
   const kinds = new Map<string, BuildKind>();
   for (const [sourceID, source] of Object.entries(plan?.sources ?? {})) {
      if (!kinds.has(source.sourceEntityId)) {
         kinds.set(source.sourceEntityId, buildKindOf(compiled, sourceID));
      }
   }
   return kinds;
}

/**
 * A failed build's class: `billed_read_lost` when its warehouse read was
 * charged and not captured, else its `BuildRetryable` (false deterministic,
 * true transient, undefined unclassified).
 */
export function failureClassOf(
   err: unknown,
   retryable: BuildRetryable,
): Exclude<FailureClass, "none"> {
   for (const e of causeChain(err)) {
      if (e instanceof BilledReadNotCapturedError) return "billed_read_lost";
   }
   if (retryable === false) return "deterministic";
   if (retryable === true) return "transient";
   return "unclassified";
}

/** Where a run builds, for {@link RunTelemetry}. */
interface RunLocation {
   environmentName?: string;
   /** The package version the run builds; absent or null when unversioned. */
   version?: string | null;
}

type SourceTally = Record<
   "built" | "reused" | "refused" | "failed" | "cancelled",
   number
>;

/** One run's identity and its per-source tally, for the run events. */
export class RunTelemetry {
   readonly tally: SourceTally = {
      built: 0,
      reused: 0,
      refused: 0,
      failed: 0,
      cancelled: 0,
   };
   /**
    * The addresses this run built, so a host's reference to one of them is
    * not counted again as reused.
    */
   readonly builtAddresses = new Set<string>();

   constructor(
      readonly runId: string,
      readonly mode: MaterializationMode,
      readonly packageName: string,
      /**
       * Where the run builds: its environment, and the package version it
       * builds (absent on an unversioned package). On every run and build
       * event, so a log pipeline can attribute a build without the run record.
       */
      readonly where: RunLocation = {},
      /** When the run started, which its duration is measured from. */
      readonly startedAtMs: number = Date.now(),
   ) {}

   /** The fields every run and build event of this run carries. */
   identity(): {
      runId: string;
      packageName: string;
      environmentName?: string;
      version?: string;
   } {
      const { environmentName, version } = this.where;
      return {
         runId: this.runId,
         packageName: this.packageName,
         ...(environmentName ? { environmentName } : {}),
         ...(version ? { version } : {}),
      };
   }

   /** `materialization.run.started`, once the run holds its tables. */
   started(trigger: RunTrigger, sourceCount: number): void {
      logger.info("materialization.run.started", {
         ...this.identity(),
         mode: this.mode,
         trigger,
         sourceCount,
      });
      emitEvent("publisher.build_run", {
         ...this.runEventIdentity(),
         "publisher.build_run.event": "started",
         "publisher.build_run.trigger": trigger,
         "publisher.build_run.source_count": sourceCount,
      });
   }

   /** The `publisher.build_run` attributes every run event carries. */
   private runEventIdentity(): EventAttributes<"publisher.build_run"> {
      return {
         "publisher.build_run.run_id": this.runId,
         "publisher.build_run.environment": this.where.environmentName,
         "publisher.build_run.package": this.packageName,
         "publisher.build_run.version": this.where.version ?? undefined,
         "publisher.build_run.mode": this.mode,
      };
   }

   /**
    * How the run ended, recorded once, on every terminal path: the run
    * counter and duration (`publisher_materialization_runs_total`, by mode
    * and outcome) and `materialization.run.finished` (info, warn when
    * partial, error when failed). The counts are the sources the build
    * counter counted for this run; the error that ended it, if any, is
    * reduced to its code. The run's status and manifest are written by the
    * committer (a committed run) or the lifecycle's settle (a thrown one).
    */
   finished(outcome: MaterializationOutcome, err?: unknown): void {
      const durationMs = Date.now() - this.startedAtMs;
      recordMaterializationRun(this.mode, outcome, durationMs);
      // The background runner does not log a failure reported here again.
      if (err !== undefined) markRunFailureReported(err);
      const { built, reused, refused, failed, cancelled } = this.tally;
      const level =
         outcome === "failed"
            ? "error"
            : outcome === "partial"
              ? "warn"
              : "info";
      logger[level]("materialization.run.finished", {
         ...this.identity(),
         mode: this.mode,
         outcome,
         durationMs,
         built,
         reused,
         refused,
         failed,
         ...(cancelled > 0 ? { cancelled } : {}),
         // A cancelled run's too: an abort can race a genuine failure.
         ...(err !== undefined ? errorLogFields(err) : {}),
      });
      emitEvent("publisher.build_run", {
         ...this.runEventIdentity(),
         "publisher.build_run.event": "finished",
         "publisher.build_run.outcome": outcome,
         "publisher.build_run.duration_ms": durationMs,
         "publisher.build_run.counts": jsonAttribute({
            built,
            reused,
            refused,
            failed,
            cancelled,
            ...(err !== undefined ? { code: errorCodeOf(err) } : {}),
         }),
      });
   }
}

/**
 * What a run log carries of a failure: its code, and beside a bare runtime
 * code (a timeout's `23`) the runtime's own text for it, which names the
 * failure where the number does not.
 */
function errorLogFields(err: unknown): { code: string; detail?: string } {
   const detail = runtimeErrorTextOf(err);
   return { code: errorCodeOf(err), ...(detail ? { detail } : {}) };
}

// Run failures `materialization.run.finished` already reported, so the
// background runner does not log the same failure again.
const reportedRunFailures = new WeakSet<object>();

/** Mark `err` as reported by `materialization.run.finished`. */
function markRunFailureReported(err: unknown): void {
   if (typeof err === "object" && err !== null) reportedRunFailures.add(err);
}

/** Whether `materialization.run.finished` already reported `err`. */
export function runFailureReported(err: unknown): boolean {
   return (
      typeof err === "object" && err !== null && reportedRunFailures.has(err)
   );
}

const currentRun = new AsyncLocalStorage<RunTelemetry>();

/** The `publisher.build` attributes every source event carries: its run and its source. */
function buildEventIdentity(
   source: {
      sourceEntityId?: string;
      sourceName: string;
      kind: BuildKind;
      tier: BuildTier;
      physicalTableName?: string;
   },
   run: RunTelemetry | undefined,
): EventAttributes<"publisher.build"> {
   return {
      "publisher.build.run_id": run?.runId,
      "publisher.build.environment": run?.where.environmentName,
      "publisher.build.package": run?.packageName,
      "publisher.build.version": run?.where.version ?? undefined,
      "publisher.build.run_mode": run?.mode,
      "publisher.build.source_entity_id": source.sourceEntityId,
      "publisher.build.source_name": source.sourceName,
      "publisher.build.kind": source.kind,
      "publisher.build.tier": source.tier,
      "publisher.build.physical_table":
         source.physicalTableName && run?.mode === "auto"
            ? source.physicalTableName
            : undefined,
   };
}

/** Run `fn` with `run` as the run every source event in it belongs to. */
export function withRunTelemetry<T>(
   run: RunTelemetry,
   fn: () => Promise<T>,
): Promise<T> {
   return currentRun.run(run, fn);
}

/** The fields every build event carries. */
interface SourceIdentity {
   kind: BuildKind;
   tier: BuildTier;
   sourceEntityId: string;
   sourceName: string;
   /** Logged only when Publisher made the name (an auto-run). */
   physicalTableName?: string;
}

function sourceFields(source: SourceIdentity, run: RunTelemetry | undefined) {
   return {
      ...(run ? run.identity() : {}),
      sourceEntityId: source.sourceEntityId,
      sourceName: source.sourceName,
      kind: source.kind,
      tier: source.tier,
      ...(source.physicalTableName && run?.mode === "auto"
         ? { physicalTable: source.physicalTableName }
         : {}),
   };
}

/**
 * A source the run built: counted, timed when the build did work (a skipped
 * incremental refresh reports no duration), and logged as
 * `materialization.build.finished`.
 */
export function reportSourceBuilt(
   source: SourceIdentity,
   entry: Pick<
      ManifestEntry,
      "buildDurationMs" | "rowCount" | "queryCostBytes" | "refresh"
   >,
   /** An extract table's files and bytes after the build. */
   storedTable?: StoredTableFacts,
): void {
   const run = currentRun.getStore();
   if (run) {
      run.tally.built++;
      run.builtAddresses.add(source.sourceEntityId);
   }
   const method: BuildMethod = entry.refresh === "delta" ? "delta" : "full";
   recordBuildOutcome({
      kind: source.kind,
      tier: source.tier,
      outcome: "built",
   });
   const durationMs = entry.buildDurationMs ?? undefined;
   if (durationMs !== undefined) {
      recordBuildDuration(durationMs, {
         kind: source.kind,
         tier: source.tier,
         method,
      });
   }
   recordBuildReadBytes(entry.queryCostBytes, source.tier);
   logger.info("materialization.build.finished", {
      ...sourceFields(source, run),
      method,
      ...(durationMs !== undefined ? { durationMs } : {}),
      ...(typeof entry.rowCount === "number" ? { rows: entry.rowCount } : {}),
      // Whenever the warehouse reported it, 0 included (a cached BigQuery read
      // bills nothing). Absent means not reported, never zero: queryCostBytes
      // is null when the backend reports no cost.
      ...(typeof entry.queryCostBytes === "number"
         ? { bytesRead: entry.queryCostBytes }
         : {}),
      ...(entry.refresh === "none" ? { refresh: "skipped" } : {}),
      ...(storedTable ? { storedTable } : {}),
   });
   emitEvent("publisher.build", {
      ...buildEventIdentity(source, run),
      "publisher.build.method": method,
      "publisher.build.outcome": "built",
      "publisher.build.duration_ms": durationMs,
      "publisher.build.rows":
         typeof entry.rowCount === "number" ? entry.rowCount : undefined,
      "publisher.build.bytes_read":
         typeof entry.queryCostBytes === "number"
            ? entry.queryCostBytes
            : undefined,
      "publisher.build.refresh":
         entry.refresh === "none" ? "skipped" : undefined,
      "publisher.build.stored_table": jsonAttribute(storedTable),
   });
}

/**
 * A source whose build failed, or was cut short by the run's cancellation:
 * counted (a failure with its class), timed when its build had started, and
 * logged as `materialization.build.failed` at warn, or error when the failure
 * is unclassified (nothing recognized it, so it may be Publisher's own fault).
 * A cancellation is logged at info: it was asked for.
 */
export function reportSourceFailed(
   source: SourceIdentity & {
      method: BuildMethod;
      /** Absent when the source failed before its build started. */
      durationMs?: number;
   },
   err: unknown,
   retryable: BuildRetryable,
   cancelled: boolean,
): void {
   const run = currentRun.getStore();
   const failureClass: FailureClass = cancelled
      ? "none"
      : failureClassOf(err, retryable);
   if (failureClass === "none") {
      if (run) run.tally.cancelled++;
      recordBuildOutcome({
         kind: source.kind,
         tier: source.tier,
         outcome: "cancelled",
      });
   } else {
      if (run) run.tally.failed++;
      recordBuildOutcome({
         kind: source.kind,
         tier: source.tier,
         outcome: "failed",
         failureClass,
      });
   }
   if (source.durationMs !== undefined) {
      recordBuildDuration(source.durationMs, {
         kind: source.kind,
         tier: source.tier,
         method: source.method,
      });
   }
   const level =
      failureClass === "none"
         ? "info"
         : failureClass === "unclassified"
           ? "error"
           : "warn";
   logger[level]("materialization.build.failed", {
      ...sourceFields(source, run),
      method: source.method,
      ...(source.durationMs !== undefined
         ? { durationMs: source.durationMs }
         : {}),
      outcome: failureClass === "none" ? "cancelled" : "failed",
      failureClass,
      ...errorLogFields(err),
   });
   emitEvent("publisher.build", {
      ...buildEventIdentity(source, run),
      "publisher.build.method": source.method,
      "publisher.build.outcome":
         failureClass === "none" ? "cancelled" : "failed",
      "publisher.build.failure_class": failureClass,
      // The code only: an error's text can quote a statement's literals.
      "publisher.build.reason": errorCodeOf(err),
      "publisher.build.duration_ms": source.durationMs,
   });
}

/**
 * A source the eligibility gate refused: counted, and logged as
 * `materialization.build.refused` with the refusal's reason code. The gate's
 * message stays on the run's record: it can name a given or a field. Warn
 * on an orchestrated run, whose host should not instruct a source the plan
 * refused; info on an auto-run, where the package warning already says so.
 */
export function reportSourceRefused(
   source: Omit<SourceIdentity, "sourceEntityId" | "physicalTableName"> & {
      sourceEntityId?: string;
   },
   reason: string | undefined,
): void {
   const run = currentRun.getStore();
   if (run) run.tally.refused++;
   recordBuildOutcome({
      kind: source.kind,
      tier: source.tier,
      outcome: "refused",
   });
   logger[run?.mode === "orchestrated" ? "warn" : "info"](
      "materialization.build.refused",
      {
         ...(run ? run.identity() : {}),
         ...(source.sourceEntityId
            ? { sourceEntityId: source.sourceEntityId }
            : {}),
         sourceName: source.sourceName,
         kind: source.kind,
         tier: source.tier,
         ...(reason ? { reason } : {}),
      },
   );
   emitEvent("publisher.build", {
      ...buildEventIdentity(source, run),
      "publisher.build.outcome": "refused",
      "publisher.build.reason": reason,
   });
}

/**
 * Log a build plan derivation's findings (`domain/plan_diagnostic.ts`), each
 * at its level with its message and fields and the package's name, and count
 * a skipped connection digest. The one place a plan's findings are logged,
 * whichever thread derived the plan: the facade's load, a run's own plan
 * (`run_plan.ts`), and a finding a run's direct read of a source reports.
 * `packageName` defaults to the current run's.
 */
export function reportPlanDiagnostics(
   diagnostics: readonly PlanDiagnostic[],
   packageName: string | undefined = currentRun.getStore()?.packageName,
): void {
   for (const { code, level, message, fields } of diagnostics) {
      recordPlanFinding(code);
      if (code === "connection_digest_skipped") recordConnectionDigestSkipped();
      logger[level](message, {
         ...(packageName !== undefined ? { packageName } : {}),
         ...fields,
      });
   }
}

/** Record each eligibility refusal a derivation counted, once per adopted plan. */
export function recordEligibilityRefusals(counts: EligibilityRefusals): void {
   for (const [reason, count] of Object.entries(counts)) {
      for (let i = 0; i < (count ?? 0); i++) {
         recordEligibilityRefused(reason as keyof EligibilityRefusals);
      }
   }
}

/** Record each source and file an adopted plan left out, once per adopted plan. */
export function recordOmissions(
   plan: Pick<WireBuildPlan, "omittedSources" | "omittedFiles"> | null,
): void {
   recordPlanOmissions([
      ...(plan?.omittedSources ?? []),
      ...(plan?.omittedFiles ?? []),
   ]);
}

/**
 * Report the plan of stored tables that a worker made with a version's saves:
 * its findings, how long it took, and whether it failed.
 */
export function reportPlanMade(
   {
      diagnostics,
      planMs,
      storedTables,
   }: {
      diagnostics: readonly PlanDiagnostic[];
      planMs?: number;
      storedTables?: { facts?: object };
   },
   packageName: string,
): void {
   reportPlanDiagnostics(diagnostics, packageName);
   if (planMs === undefined) return;
   recordBuildPlanComputeDuration(planMs, "worker");
   if (storedTables?.facts && "failed" in storedTables.facts) {
      recordBuildPlanComputeFailed();
   }
}

/**
 * Count what the plan that a load adopts does not build: the declarations it
 * refuses, what it left out, and each connection in `unresolved`, whose digest
 * it lacks.
 */
export function reportAdoptedPlan(
   plan: Pick<PackagePlan, "eligibilityRefused" | "plan"> | null,
   unresolved: readonly string[],
): void {
   if (plan) {
      recordEligibilityRefusals(plan.eligibilityRefused);
      recordOmissions(plan.plan);
   }
   for (const _name of unresolved) recordConnectionDigestSkipped();
}

/**
 * Which reclaim pass ran (`materialization.reclaim.finished`'s `pass`): a
 * run's retired tables
 * (`retired_runs`), the tables a readable name replaced (`renamed`), an
 * archived version's (`version_archived`), the reclaim a version owed
 * (`owed`), a deleted version's (`version_deleted`), the sweep at
 * startup (`startup`), and the tables swept runs wrote (`swept`).
 */
type ReclaimPass =
   | "retired_runs"
   | "renamed"
   | "version_archived"
   | "owed"
   | "version_deleted"
   | "package_deleted"
   | "startup"
   | "swept";

interface ReclaimTally {
   dropped: number;
   failed: number;
   kept: number;
}

const currentReclaim = new AsyncLocalStorage<ReclaimTally>();

/**
 * Run one reclaim pass, then log what it did as
 * `materialization.reclaim.finished` (info; warn when a drop failed): the
 * tables it dropped, failed to drop and kept, and how long it
 * took. A pass that touched no table logs nothing. A pass run inside
 * another is counted in the outer one.
 */
export async function withReclaimReport<T>(
   pass: ReclaimPass,
   fields: {
      environmentName?: string;
      packageName?: string;
      runId?: string;
      versionId?: string;
   },
   fn: () => Promise<T>,
): Promise<T> {
   if (currentReclaim.getStore()) return fn();
   const tally: ReclaimTally = { dropped: 0, failed: 0, kept: 0 };
   const startedAt = Date.now();
   try {
      return await currentReclaim.run(tally, fn);
   } finally {
      const { dropped, failed, kept } = tally;
      if (dropped + failed + kept > 0) {
         logger[failed > 0 ? "warn" : "info"](
            "materialization.reclaim.finished",
            {
               pass,
               ...fields,
               dropped,
               failed,
               kept,
               durationMs: Date.now() - startedAt,
            },
         );
      }
   }
}

/** Record a best-effort table drop, and count it in the reclaim pass it is in. */
export function recordDropTables(
   outcome: "success" | "failed",
   tier: BuildTier,
   occasion: DropOccasion,
): void {
   const tally = currentReclaim.getStore();
   if (tally) tally[outcome === "success" ? "dropped" : "failed"]++;
   recordDropTablesMetric(outcome, tier, occasion);
}

/** Count a table a reclaim pass decided to keep. */
export function reportReclaimKept(): void {
   const tally = currentReclaim.getStore();
   if (tally) tally.kept++;
}

/** A source the run carried forward instead of building: counted only. */
export function reportSourceReused(kind: BuildKind, tier: BuildTier): void {
   const run = currentRun.getStore();
   if (run) run.tally.reused++;
   recordBuildOutcome({ kind, tier, outcome: "reused" });
}

/**
 * How many sources a run built, failed on, and reused, counted from what the
 * build returned (an instruction can be skipped without building).
 * `failures` is the authority on what failed. `instructed` is the generation
 * each of the run's instructions built, by address: an entry this run wrote
 * names it, or is a refresh of it that applied nothing (which keeps its
 * table's generation, the build before); any other entry rode the manifest
 * from an earlier build, reused.
 */
export function tallySources(
   entries: Record<string, ManifestEntry>,
   failures: Record<string, SourceFailure>,
   carried: Record<string, ManifestEntry>,
   instructed: ReadonlyMap<string, number | undefined>,
): { sourcesBuilt: number; sourcesFailed: number; sourcesReused: number } {
   // An extract a --source run left alone rides the manifest with its old
   // generation: reused, not built, so built, failed and reused cover every
   // entry.
   const reused = new Set(Object.keys(carried).filter((id) => !failures[id]));
   let built = 0;
   for (const entry of Object.values(entries)) {
      const id = entry.sourceEntityId!;
      if (carried[id]) continue;
      if (builtThisRun(entry, instructed)) built++;
      else if (!failures[id]) reused.add(id);
   }
   return {
      sourcesBuilt: built,
      sourcesFailed: Object.keys(failures).length,
      sourcesReused: reused.size,
   };
}

/** Whether this run's instruction for `entry`'s address wrote it. */
function builtThisRun(
   entry: ManifestEntry,
   instructed: ReadonlyMap<string, number | undefined>,
): boolean {
   const id = entry.sourceEntityId!;
   if (!instructed.has(id)) return false;
   const generation = instructed.get(id);
   return (
      generation === undefined ||
      entryGeneration(entry) === generation ||
      entry.refresh === "none"
   );
}

/**
 * Record how each run a store sweep settled ended, as a run's own end is
 * recorded ({@link RunTelemetry.finished}): counted in
 * `publisher_materialization_runs_total` and its duration under outcome
 * `swept` and the mode its record names, and `materialization.run.finished`
 * at warn. A sweep settles a run no process is running (its lease lapsed,
 * or a restart interrupted it), so the run never recorded its own end. Its
 * record is already FAILED with the sweep's error.
 */
export function recordSweptRuns(runs: readonly Materialization[]): void {
   for (const run of runs) {
      const mode: MaterializationMode =
         run.mode === "orchestrated" ? "orchestrated" : "auto";
      const durationMs = Math.max(
         0,
         (run.completedAt ?? new Date()).getTime() - run.createdAt.getTime(),
      );
      recordMaterializationRun(mode, "swept", durationMs);
      logger.warn("materialization.run.finished", {
         runId: run.id,
         packageName: run.packageName,
         environmentId: run.environmentId,
         ...(run.version !== null ? { version: run.version } : {}),
         mode,
         outcome: "swept",
         durationMs,
      });
   }
}
