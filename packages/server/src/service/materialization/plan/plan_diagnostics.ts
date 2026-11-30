// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How the planner hands its findings to its caller instead of logging them
 * (`domain/plan_diagnostic.ts`). A derivation runs inside
 * {@link collectPlanDiagnostics}, which gathers every finding reported in it,
 * across awaits, into the caller's list; the caller logs and counts them once
 * the derivation returns (the facade's load, the run's plan in
 * `run/run_plan.ts`, the package-load worker, which returns them with its
 * plan). A finding reported outside any derivation, from a per-source
 * reader a run calls directly, goes to the observer the run installs.
 */

import { AsyncLocalStorage } from "async_hooks";
import type {
   PlanDiagnostic,
   PlanDiagnosticLevel,
   PlanFindingCode,
} from "../domain/plan_diagnostic";

const collecting = new AsyncLocalStorage<PlanDiagnostic[]>();
let unscoped: ((diagnostic: PlanDiagnostic) => void) | undefined;

/** Report one finding to the derivation it happened in. */
export function reportPlanDiagnostic(
   level: PlanDiagnosticLevel,
   code: PlanFindingCode,
   message: string,
   fields: Record<string, unknown>,
): void {
   const diagnostic: PlanDiagnostic = { code, level, message, fields };
   const into = collecting.getStore();
   if (into) into.push(diagnostic);
   else unscoped?.(diagnostic);
}

/**
 * Run `fn`, gathering every finding it reports into `into` (in order),
 * whether it returns, resolves or throws.
 */
export function collectPlanDiagnostics<T>(
   into: PlanDiagnostic[],
   fn: () => T,
): T {
   return collecting.run(into, fn);
}

/**
 * Install where a finding reported outside {@link collectPlanDiagnostics}
 * goes; the last one installed wins. Returns the one it replaced.
 */
export function observeUnscopedPlanDiagnostics(
   observer: (diagnostic: PlanDiagnostic) => void,
): ((diagnostic: PlanDiagnostic) => void) | undefined {
   const previous = unscoped;
   unscoped = observer;
   return previous;
}
