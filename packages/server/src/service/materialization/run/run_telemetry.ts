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
 * `report*` functions per source, and the label helpers. Read by the service,
 * the instructed build and the run lifecycle.
 */

import type { RunPlan } from "./run_plan";
import { instructionTier } from "../domain/placement";
import { AsyncLocalStorage } from "async_hooks";
import { causeChain } from "../../../driver_errors";
import { errorCodeOf, runtimeErrorTextOf } from "../../../error_code";
import { logger } from "../../../logger";
import {
   type BuildKind,
   type BuildMethod,
   type BuildTier,
   type FailureClass,
   type MaterializationMode,
   type MaterializationOutcome,
   recordBuildDuration,
   recordBuildOutcome,
   recordBuildReadBytes,
   recordMaterializationRun,
} from "../../../materialization_metrics";
import {
   isPersistedQuerySourceID,
   PERSISTED_VIEW_COMPANION_SUFFIX,
} from "../domain/table_plans";
import {
   type BuildInstruction,
   type BuildPlan,
   isLegacyFailedEntry,
   type ManifestEntry,
   type SourceFailure,
} from "../domain/types";
import type { BuildRetryable } from "./build_failure_class";
import { BilledReadNotCapturedError } from "./passthrough/bigquery";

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
   compiled: Pick<RunPlan, "tables">,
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
   compiled: Pick<RunPlan, "tables">,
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

/** The tier an instruction builds into, decided as the build decides it. */
export function buildTierOf(
   instruction: Pick<BuildInstruction, "destination">,
): BuildTier {
   return instructionTier(instruction);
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
export interface RunLocation {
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
      /** When the run started, which its duration is measured from. */
      readonly startedAtMs: number = Date.now(),
      /**
       * Where the run builds: its environment, and the package version it
       * builds (absent on an unversioned package). On every run and build
       * event, so a log pipeline can attribute a build without the run record.
       */
      readonly where: RunLocation = {},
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
      | "buildDurationMs"
      | "rowCount"
      | "queryCostBytes"
      | "refresh"
      | "storageDestinationName"
   >,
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
      ...(entry.storageDestinationName
         ? { destinationName: entry.storageDestinationName }
         : {}),
      ...(entry.refresh === "none" ? { refresh: "skipped" } : {}),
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
      /** The configured destination name, for a `storage=` build. */
      destination?: string;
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
      ...(source.destination ? { destinationName: source.destination } : {}),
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
 * `failures` is the authority on what failed; a legacy entry mirroring a
 * failure (`ManifestEntry.error`) is excluded from the other counts so one
 * lost source is not also reported as built or reused.
 */
export function tallySources(
   entries: Record<string, ManifestEntry>,
   failures: Record<string, SourceFailure>,
   carried: Record<string, ManifestEntry>,
): { sourcesBuilt: number; sourcesFailed: number; sourcesReused: number } {
   const built = Object.values(entries).filter(
      (e) => !isLegacyFailedEntry(e) && !carried[e.sourceEntityId!],
   );
   return {
      sourcesBuilt: built.length,
      sourcesFailed: Object.keys(failures).length,
      sourcesReused: Object.keys(carried).filter((id) => !failures[id]).length,
   };
}
