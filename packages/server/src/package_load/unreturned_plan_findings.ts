// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Where the findings of a worker's build plan go when the plan never comes
 * back: the job timed out, the worker exited, or the load failed. The worker
 * sends each model's findings as it collects them, the pool holds them for
 * the job, and on such a failure hands them here; materialization installs
 * the observer that logs and counts them, as it does a returned plan's
 * (`run_telemetry.reportPlanDiagnostics`). A leaf, so the pool and the
 * facade never import each other.
 */

import type { PlanDiagnostic } from "../service/materialization/domain/plan_diagnostic";

type UnreturnedPlanFindings = (
   diagnostics: readonly PlanDiagnostic[],
   packageName: string,
) => void;

let observer: UnreturnedPlanFindings | undefined;

/** Hand a failed job's plan findings to the installed observer. */
export function reportUnreturnedPlanFindings(
   diagnostics: readonly PlanDiagnostic[],
   packageName: string,
): void {
   if (diagnostics.length > 0) observer?.(diagnostics, packageName);
}

/**
 * Install where a failed job's plan findings go; the last one installed
 * wins. Returns the one it replaced.
 */
export function observeUnreturnedPlanFindings(
   o: UnreturnedPlanFindings,
): UnreturnedPlanFindings | undefined {
   const previous = observer;
   observer = o;
   return previous;
}
