// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The given binder: where a caller's given values are checked against a
 * model's declarations, and where a failure is told apart as a given
 * failure. A thin adapter over today's checks, shaped like the Malloy API
 * that would replace it (`Model.bindGivens(supplied)` answering
 * `{ok, bound}` or `{ok: false, problems}`), so that API is one swap here.
 *
 * Where two checks disagree (which codes count as a given failure), both
 * are kept, each marked, rather than merged: merging would change an answer.
 */

import type { GivenValue } from "@malloydata/malloy";
import type { BadRequestError } from "../../errors";
import { assertFilterGivensParse } from "./given";

/** A model's declared givens, as its given surface reports them. */
type DeclaredGivens = readonly { name?: string; type?: string }[];

/** What binding a caller's givens answers. */
type GivenBinding =
   | { ok: true; bound: Record<string, GivenValue> | undefined }
   | { ok: false; problems: BadRequestError[] };

/** Binds a caller's givens against one model's declarations. */
export class GivenBinder {
   private constructor(private readonly declared: DeclaredGivens | undefined) {}

   /** The binder for a model whose given surface is `declared`. */
   static of(declared: DeclaredGivens | undefined): GivenBinder {
      return new GivenBinder(declared);
   }

   /**
    * Check `supplied` before a query runs. Today that is the `filter<T>`
    * parse ({@link assertFilterGivensParse}); every other check (an unknown
    * name, a value of the wrong type, a missing value) is Malloy's, when the
    * query binds them.
    */
   bindGivens(supplied: Record<string, GivenValue> | undefined): GivenBinding {
      // MALLOY-GAP(unfiled): Model.bindGivens (every problem, typed, before
      // a query compiles; Malloy checks a filter<T> value only at SQL time)
      try {
         assertFilterGivensParse(this.declared, supplied);
      } catch (err) {
         return { ok: false, problems: [err as BadRequestError] };
      }
      return { ok: true, bound: supplied };
   }

   /** {@link bindGivens}, throwing its first problem: the caller's 400. */
   assertBound(supplied: Record<string, GivenValue> | undefined): void {
      const binding = this.bindGivens(supplied);
      if (!binding.ok) throw binding.problems[0];
   }
}

/**
 * Whether `err` is Malloy refusing a caller's given value at run time: a
 * `runtime-given-*` code on the error itself. Duck-typed on `.code`:
 * Malloy's `MalloyCompileError` is not root-exported. The query route, the
 * compile route and a stored answer's fallback to live read it.
 */
export function isRuntimeGivenError(err: unknown): boolean {
   // MALLOY-GAP(unfiled): Model.bindGivens / an exported isGivenError. This
   // reads `runtime-given-*` only, where isGivenBindingFailure also reads
   // `compiler-given-*` and a MalloyError's problems; kept apart because
   // merging them changes which failures answer 400.
   const code = (err as { code?: unknown })?.code;
   return typeof code === "string" && code.startsWith("runtime-given-");
}

/**
 * Whether `err` is Malloy refusing to BIND a given: the runtime form carries
 * a `runtime-given-*` code on the error itself, while a prepare-time failure
 * arrives as a `MalloyError` whose `problems` carry a `compiler-given-*` one.
 * Duck-typed on `.code` for the same reason as {@link isRuntimeGivenError}.
 */
export function isGivenBindingFailure(err: unknown): boolean {
   // MALLOY-GAP(unfiled): Model.bindGivens / an exported isGivenError
   const isGivenCode = (code: unknown): boolean =>
      typeof code === "string" &&
      (code.startsWith("runtime-given-") || code.startsWith("compiler-given-"));
   if (isGivenCode((err as { code?: unknown })?.code)) return true;
   const problems = (err as { problems?: unknown })?.problems;
   return (
      Array.isArray(problems) &&
      problems.some((p) => isGivenCode((p as { code?: unknown })?.code))
   );
}

/** Whether `err` is Malloy's "a given has no value" while describing a model. */
export function isUnboundGivenError(err: unknown): boolean {
   // MALLOY-GAP(unfiled): Model.bindGivens / an exported isGivenError
   return (err as { code?: unknown })?.code === "compiler-given-no-value";
}

/**
 * A value for each given with no default, for a compile that only asks
 * whether a query compiles: `null`, or an empty filter for a `filter<T>`
 * given, whose SQL needs a filter literal (as model_info.ts does for the same
 * reason).
 */
export function placeholderGivens(
   givens:
      | readonly { name?: string; type?: string; default?: unknown }[]
      | undefined,
): Record<string, GivenValue> {
   const out: Record<string, GivenValue> = {};
   for (const given of givens ?? []) {
      if (!given.name || given.default !== undefined) continue;
      out[given.name] = /^filter\b/i.test(given.type ?? "") ? "" : null;
   }
   return out;
}
