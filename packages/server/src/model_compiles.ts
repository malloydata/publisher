// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Counts every compile of a model, by the reason the server had for it, as
 * `publisher_model_compiles_total`. A server that is ready should compile a
 * model only for a reason it can name: a compile no entry point named is
 * counted as `unnamed`.
 *
 * - **Where it counts.** At `Malloy.compile`, the one function every compile
 *   goes through, so a call site added later is counted without being told
 *   to. {@link countModelCompiles} puts the count there, once in each thread.
 * - **What it counts.** One for each text Malloy makes a model of: a model
 *   file, a notebook cell, a file Publisher wrote. An import compiled along
 *   with its importer is not counted apart. A query over a compiled model is
 *   not a model: neither a caller's nor one Publisher wrote (a gate's probe).
 * - **The reason.** The scope {@link withCompileReason} opened, which the entry
 *   points open: a publish, a bind, a reload. The load worker has no scope of
 *   the request that sent it work, so it tells the main thread of each compile
 *   and the pool counts it under the reason its job was sent with, or as
 *   `unnamed` when the job was given up meanwhile.
 * - **What it cannot show.** A version loaded again because of a bind, a reload
 *   or a check counts under that reason, though its models were compiled before.
 */

import { Malloy } from "@malloydata/malloy";
import { AsyncLocalStorage } from "async_hooks";
import { lazyCounter, withMetrics } from "./telemetry";

/** Why a model is compiled; each is a value of the metric's `reason`. */
const COMPILE_REASONS = [
   /** Before the server reports ready. */
   "startup",
   /** A publish, or a package added. */
   "publish",
   /** A version brought back from the archive, or made `latest`. */
   "placement",
   /** Stored tables bound: a manifest named by a host, or a run's own tables. */
   "bind",
   /** The plan of a run that builds stored tables. */
   "build_plan",
   /** The capture of a version's input contract. */
   "capture",
   /** A file of a package under development changed: a watched save, a report written. */
   "edit",
   /** A reload somebody asked for. */
   "reload",
   /** A check that serves nothing: `/compile` of a file or a package, a dry run. */
   "check",
] as const;
type CompileReason = (typeof COMPILE_REASONS)[number];

/** The label of a compile that no entry point named. */
export const UNNAMED_COMPILE = "unnamed";

/** A reason as counted. */
export type CountedCompileReason = CompileReason | typeof UNNAMED_COMPILE;

/**
 * `open` ends with the work the reason was given for. A timer or a retry
 * that work left behind keeps its async context, and must not keep its reason.
 */
interface ReasonScope {
   readonly reason: CompileReason;
   open: boolean;
}

const reasons = new AsyncLocalStorage<ReasonScope>();

/** The reason in force here, or `unnamed`. */
export function currentCompileReason(): CountedCompileReason {
   const scope = reasons.getStore();
   return scope?.open ? scope.reason : UNNAMED_COMPILE;
}

/**
 * Run `fn` with every model compile it causes, in the load worker too, counted
 * under `reason`. For an entry point only: work a query may also cause (a load,
 * say) must not name itself, or a compile while serving would read as expected.
 * The innermost reason counts, but at startup, when every compile is startup's.
 */
export async function withCompileReason<T>(
   reason: CompileReason,
   fn: () => Promise<T>,
): Promise<T> {
   if (currentCompileReason() === "startup") return fn();
   const scope: ReasonScope = { reason, open: true };
   try {
      return await reasons.run(scope, fn);
   } finally {
      scope.open = false;
   }
}

const compiles = lazyCounter(
   "publisher_model_compiles_total",
   "Models compiled: model files, notebook cells and files Publisher wrote, never queries. Label: reason (startup, publish, placement, bind, build_plan, capture, edit, reload, check, or unnamed for a compile no entry point asked for, such as one a query had to wait for).",
);

/** Count one compile under `reason`. A simulated bind's too: the CPU is spent. */
export function recordModelCompile(reason: CountedCompileReason): void {
   withMetrics(() => compiles().add(1, { reason }));
}

/**
 * Export every reason at zero, once a meter provider is registered: a server
 * that has compiled nothing then says so, instead of having no such series.
 */
export function exportCompileCounts(): void {
   for (const reason of [...COMPILE_REASONS, UNNAMED_COMPILE])
      withMetrics(() => compiles().add(0, { reason }));
}

type CompileRequest = Parameters<typeof Malloy.compile>[0];

/** Whether `request` makes a model, rather than a query over one. */
function makesModel(request: CompileRequest): boolean {
   if (request.restrictedMode) return false;
   return request.model === undefined || request.method === "extendModel";
}

let onModelCompile: (() => void) | undefined;

/**
 * Report each model compile of this thread to `report`, from here on. By
 * default it is counted under the reason in force; the load worker sends it to
 * the main thread instead. A second call replaces the first one's `report`.
 */
export function countModelCompiles(
   report: () => void = () => recordModelCompile(currentCompileReason()),
): void {
   const installed = onModelCompile !== undefined;
   onModelCompile = report;
   if (installed) return;
   const compile = Malloy.compile;
   Malloy.compile = function (this: unknown, request: CompileRequest) {
      if (makesModel(request)) onModelCompile?.();
      return compile.call(Malloy, request);
   } as typeof Malloy.compile;
}
