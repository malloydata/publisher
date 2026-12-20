// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One resolver for a stored upstream handle, under one of two policies:
 * `resolve(handle, facts, overlay, policy)`.
 *
 * - `facts`: what is bound. Serving: the version's snapshot at the query's
 *   pin (the binding store, `binding.ts`). A build: the run's manifest as
 *   it was seeded, from the host's manifest and references or the run
 *   store (`build_resolution.ts`).
 * - `overlay`: this run's own built entries, read over `facts` for the
 *   handles the run built. Serving passes none.
 * - `policy`: where serving and a build differ, and nowhere else
 *   ({@link ResolutionPolicy}): which bound ages a table at the pin, what a
 *   withdrawn or refusing mark does against a moved table, and whose pin it
 *   is (the query's, or the build's, which reads the overlay).
 *
 * A handle resolves to a table read (fresh, or stale within its bound),
 * live (no table, and nothing refuses), or refused: a table the facts do not
 * admit at the pin (another connection, a storage destination), a mark the
 * policy honors (withdrawn, never built, expired under `refuse`), or a
 * table moved since its build.
 *
 * Pure: the facts age their own tables; no clock is read here.
 */

import type { Freshness } from "./freshness";

/**
 * Where serving and a build resolve a handle differently. Serving's and the
 * build's are {@link SERVING_POLICY} and {@link BUILD_POLICY}; changing a
 * field of either changes what a query or a build reads.
 */
export interface ResolutionPolicy {
   /**
    * Which bound ages a table at the pin: its own, at the pin's instant
    * (`own-bound`), or none, because the reader's window was applied when
    * the run was planned (`planned`: a run rebuilds an input past it first,
    * or builds from the warehouse instead).
    */
   readonly freshness: "own-bound" | "planned";
   /**
    * What decides a handle whose table is not read: its withdrawn or
    * refusing mark, refused, or its declared fallback, live (`fallback`).
    * Or the table is read whatever serving marked, behind the build's
    * drift check, which refuses a table moved since its build
    * (`drift-check`).
    */
   readonly marks: "fallback" | "drift-check";
   /**
    * Whose pin it is: a query's, over the facts alone (`query`), or a
    * build's, over the facts with this run's own built entries read first
    * (`build`).
    */
   readonly pin: "query" | "build";
}

/** How serving resolves a handle, at each query's pin. */
export const SERVING_POLICY: ResolutionPolicy = Object.freeze({
   freshness: "own-bound",
   marks: "fallback",
   pin: "query",
});

/** How a build resolves an upstream handle, at each build's pin. */
export const BUILD_POLICY: ResolutionPolicy = Object.freeze({
   freshness: "planned",
   marks: "drift-check",
   pin: "build",
});

/** Why no table of a stored handle whose fallback refuses live serves. */
export type RefusedCode =
   | "load-table-expired"
   | "load-table-unbuilt"
   | "load-table-withdrawn";

/** A table moved since its build (the build's drift check). */
export type MovedCode = "upstream-moved";

/** Why the facts do not admit a table at the pin: a code, and its destination. */
export interface Admission {
   readonly code: string;
   readonly destination?: string;
}

/** One table a handle may read. */
export interface Candidate<A extends Admission> {
   /** Its age at the pin's instant, by its own bound. */
   age(): Freshness;
   /** Why the pin does not admit it, if it does not. */
   admit?(): A | undefined;
}

/** What the facts hold for one handle. */
export interface HandleFacts<A extends Admission> {
   /** The tables bound for it, in the order the facts name them. */
   readonly tables: readonly Candidate<A>[];
   /**
    * Its mark: planned with a fallback that refuses live, or stamped so on
    * a table, with whether a table was ever built and whether serving
    * withdrew it.
    */
   readonly refusing?: {
      readonly built?: boolean;
      readonly withdrawn?: boolean;
   };
   /** Its table moved since its build. */
   readonly moved?: boolean;
}

/** What is bound, by handle. */
export interface ResolverFacts<A extends Admission> {
   at(handle: string): HandleFacts<A> | undefined;
}

/** The tables this run built, by handle, read over the facts. */
export interface Overlay<A extends Admission> {
   get(handle: string): HandleFacts<A> | undefined;
}

/** No run's own tables: serving's overlay, and a lone entry's. */
export const NO_OVERLAY: Overlay<never> = Object.freeze({
   get: () => undefined,
});

/** A handle's resolution. */
export type Resolution<A extends Admission> =
   /** A table is read: within its window, or past it and within its bound. */
   | { state: "bind"; freshness: "fresh" | "stale" }
   /** No table is read, and the source is answered live. */
   | { state: "live" }
   /** No table is read, and its mark refuses live. */
   | { state: "refused"; code: RefusedCode }
   /** Its table moved since its build. */
   | { state: "refused"; code: MovedCode }
   /** The facts do not admit its table. */
   | ({ state: "refused" } & A);

/**
 * Why no table of refusing `table` serves: never built
 * (`load-table-unbuilt`), built and taken out of serving for drift or an
 * incompatibility (`load-table-withdrawn`), or bound and past its bound
 * (`load-table-expired`).
 */
export function refusedCode(
   table: { built?: boolean; withdrawn?: boolean },
   held: boolean,
): RefusedCode {
   if (held) return "load-table-expired";
   if (table.withdrawn || table.built) return "load-table-withdrawn";
   return "load-table-unbuilt";
}

/**
 * `handle` resolved over `facts`, with `overlay` read first under a build's
 * pin, by `policy`: a table the facts do not admit is refused when none is
 * admitted; an admitted table within its bound (or any, when the window was
 * planned) is read, unless the drift check finds it moved; with none read,
 * a refusing mark refuses under `fallback`, and anything else is live.
 */
export function resolve<A extends Admission>(
   handle: string,
   facts: ResolverFacts<A>,
   overlay: Overlay<A>,
   policy: ResolutionPolicy,
): Resolution<A> {
   const h =
      (policy.pin === "build" ? overlay.get(handle) : undefined) ??
      facts.at(handle);
   const tables = h?.tables ?? [];
   const admitted: Candidate<A>[] = [];
   let refusal: A | undefined;
   for (const table of tables) {
      const no = table.admit?.();
      if (no === undefined) admitted.push(table);
      else refusal ??= no;
   }
   if (admitted.length === 0 && refusal !== undefined) {
      return { state: "refused", ...refusal };
   }
   const served = admitted
      .map(
         (t): Freshness =>
            policy.freshness === "own-bound" ? t.age() : "fresh",
      )
      .filter((state) => state !== "expired");
   if (served.length > 0) {
      if (policy.marks === "drift-check" && h?.moved) {
         return { state: "refused", code: "upstream-moved" };
      }
      return {
         state: "bind",
         freshness: served.includes("fresh") ? "fresh" : "stale",
      };
   }
   if (policy.marks === "fallback" && h?.refusing) {
      return {
         state: "refused",
         code: refusedCode(h.refusing, tables.length > 0),
      };
   }
   return { state: "live" };
}
