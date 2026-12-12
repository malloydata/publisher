// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How long the serving legs' compiles take, for the query pipeline
 * (`query_serving.ts`) to count: each pass of a served copy, on a load
 * worker or this thread, and each variant of a persisted view, persisted
 * query or rollup. This layer reads no clock and records no metric: the
 * pipeline installs the observer once, and it times each compile from its
 * start to the end the leg reports.
 */

import type { Leg } from "../domain/vocabulary";

/** Where a compile ran: a package-load worker, or this thread. */
export type CompilePlace = "worker" | "inline";

/** How a compile the observer is timing ended. */
type CompileEnd = (where: CompilePlace, outcome: "compiled" | "failed") => void;

/** What the legs report of a compile, for the shell to time and count. */
interface CompileObserver {
   started(leg: Leg): CompileEnd;
}

let observer: CompileObserver | undefined;

/** Report a compile's start; call what it returns once it ends. */
export function compileStarted(leg: Leg): CompileEnd {
   return observer?.started(leg) ?? (() => undefined);
}

/**
 * Run a variant's compile on this thread, reported: one whose result carries
 * an `error`, or that throws, failed; one refused by design (`refusal`)
 * never compiled and is not reported.
 */
export async function reportedVariantCompile<
   T extends { error?: unknown; refusal?: unknown },
>(leg: Leg, compile: () => Promise<T>): Promise<T> {
   const ended = compileStarted(leg);
   let variant: T;
   try {
      variant = await compile();
   } catch (err) {
      ended("inline", "failed");
      throw err;
   }
   if (variant.refusal === undefined) {
      ended("inline", variant.error === undefined ? "compiled" : "failed");
   }
   return variant;
}

/**
 * Install what the legs report their compiles to; the last one installed
 * wins. Returns the one it replaced.
 */
export function observeCompiles(
   o: CompileObserver,
): CompileObserver | undefined {
   const previous = observer;
   observer = o;
   return previous;
}
